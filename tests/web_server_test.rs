use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::Value;
use spotify_radio::audio_engine::hls_broadcaster::BroadcasterHandle;
use spotify_radio::audio_engine::NowPlayingEvent;
use spotify_radio::config::Config;
use spotify_radio::db;
use spotify_radio::web_server::{self, AppState};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{broadcast, watch};
use tower::ServiceExt;

const ADMIN_TOKEN: &str = "super-secret-admin-token-42";
const CLIENT_ID: &str = "spotify-client-id-test";
const CLIENT_SECRET: &str = "super-secret-spotify-client-secret";
const REDIRECT_URI: &str = "https://radio.example.com/admin/spotify/callback";
const ACCESS_TOKEN: &str = "secret-oauth-access-token-xyz";
const REFRESH_TOKEN: &str = "secret-oauth-refresh-token-abc";

struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn new(label: &str) -> Self {
        static COUNTER: AtomicUsize = AtomicUsize::new(0);
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "spotify-radio-web-test-{label}-{}-{nanos}-{id}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn test_config(hls_dir: &Path, with_spotify: bool) -> Config {
    Config {
        bind_addr: "127.0.0.1:0".to_owned(),
        database_url: "sqlite::memory:".to_owned(),
        admin_token: ADMIN_TOKEN.to_owned(),
        local_music_dir: hls_dir.join("music").to_string_lossy().into_owned(),
        hls_dir: hls_dir.to_string_lossy().into_owned(),
        hls_bitrate: "320k".to_owned(),
        cache_dir: hls_dir.join("cache").to_string_lossy().into_owned(),
        cache_max_mb: 64,
        spotify_client_id: with_spotify.then(|| CLIENT_ID.to_owned()),
        spotify_client_secret: with_spotify.then(|| CLIENT_SECRET.to_owned()),
        spotify_redirect_uri: with_spotify.then(|| REDIRECT_URI.to_owned()),
        lastfm_api_key: Some("secret-lastfm-key-99".to_owned()),
        acoustid_api_key: Some("secret-acoustid-key-88".to_owned()),
        jamendo_client_id: None,
        audius_trending_enabled: false,
        audius_genres: Vec::new(),
    }
}

fn sample_event(track_key: &str, title: &str, spotify_url: Option<&str>) -> NowPlayingEvent {
    NowPlayingEvent {
        track_key: track_key.to_owned(),
        title: title.to_owned(),
        artist: "Nuits Sauvages".to_owned(),
        mood: "Nocturne".to_owned(),
        bpm: Some(122.5),
        key_camelot: Some("8A".to_owned()),
        spotify_url: spotify_url.map(str::to_owned),
        cover_url: Some("https://i.scdn.co/image/cover-test".to_owned()),
        source_kind: "local".to_owned(),
        started_at: "2026-12-30T23:45:00Z".to_owned(),
    }
}

struct TestHarness {
    _dir: TempDirGuard,
    hls_dir: PathBuf,
    pool: sqlx::SqlitePool,
    events_tx: broadcast::Sender<NowPlayingEvent>,
    current_tx: watch::Sender<Option<NowPlayingEvent>>,
    state: AppState,
}

async fn setup_harness(label: &str, with_spotify: bool, auth_base_url: Option<String>) -> TestHarness {
    let dir = TempDirGuard::new(label);
    let hls_dir = dir.path().join("hls");
    std::fs::create_dir_all(&hls_dir).expect("create hls dir");
    let pool = db::init_pool("sqlite::memory:").await.expect("init memory db");
    let config = test_config(&hls_dir, with_spotify);
    let (events_tx, _) = broadcast::channel(16);
    let (current_tx, current_rx) = watch::channel(None);
    let broadcaster = BroadcasterHandle::from_channels(hls_dir.clone(), events_tx.clone(), current_rx);
    let web_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("web");
    let mut state = AppState::new(pool.clone(), config, broadcaster, web_dir);
    if let Some(base) = auth_base_url {
        state = state.with_spotify_auth_base_url(base);
    }

    TestHarness {
        _dir: dir,
        hls_dir,
        pool,
        events_tx,
        current_tx,
        state,
    }
}

async fn body_bytes(response: axum::response::Response) -> Vec<u8> {
    response
        .into_body()
        .collect()
        .await
        .expect("collect response body")
        .to_bytes()
        .to_vec()
}

async fn body_string(response: axum::response::Response) -> String {
    String::from_utf8(body_bytes(response).await).expect("utf-8 body")
}

#[test]
fn config_debug_redacts_secrets() {
    let dir = TempDirGuard::new("cfg-debug");
    let cfg = test_config(dir.path(), true);
    let rendered = format!("{cfg:?}");

    assert!(!rendered.contains(ADMIN_TOKEN), "admin_token leaked: {rendered}");
    assert!(!rendered.contains(CLIENT_SECRET), "spotify_client_secret leaked: {rendered}");
    assert!(!rendered.contains("secret-lastfm-key-99"), "lastfm_api_key leaked: {rendered}");
    assert!(!rendered.contains("secret-acoustid-key-88"), "acoustid_api_key leaked: {rendered}");

    assert!(rendered.contains("admin_token: \"[REDACTED]\""), "missing redacted admin_token: {rendered}");
    assert!(
        rendered.contains("spotify_client_secret: Some(\"[REDACTED]\")"),
        "missing redacted spotify_client_secret: {rendered}"
    );
    assert!(
        rendered.contains("lastfm_api_key: Some(\"[REDACTED]\")"),
        "missing redacted lastfm_api_key: {rendered}"
    );
    assert!(
        rendered.contains("acoustid_api_key: Some(\"[REDACTED]\")"),
        "missing redacted acoustid_api_key: {rendered}"
    );

    let mut cfg_none = cfg;
    cfg_none.spotify_client_secret = None;
    cfg_none.lastfm_api_key = None;
    cfg_none.acoustid_api_key = None;
    let rendered_none = format!("{cfg_none:?}");
    assert!(rendered_none.contains("spotify_client_secret: None"));
    assert!(rendered_none.contains("lastfm_api_key: None"));
    assert!(rendered_none.contains("acoustid_api_key: None"));
}

#[tokio::test]
async fn import_history_requires_valid_bearer_token_and_persists_listens() {
    let h = setup_harness("import", false, None).await;
    let app = web_server::router(h.state.clone());

    let valid_payload = serde_json::json!([
        {
            "ts": "2026-12-01T21:15:00Z",
            "ms_played": 180000,
            "master_metadata_track_name": "Midnight Drift",
            "master_metadata_album_artist_name": "Kiasmos",
            "master_metadata_album_album_name": "Kiasmos",
            "spotify_track_uri": "spotify:track:4uLU6hMCjMI75M1A2tKUQC",
            "reason_end": "trackdone",
            "skipped": false
        },
        {
            "ts": "2026-12-01T21:20:00Z",
            "ms_played": 45000,
            "master_metadata_track_name": null,
            "master_metadata_album_artist_name": null,
            "spotify_track_uri": null
        }
    ])
    .to_string();

    // Missing Authorization header
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/admin/import-history")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(valid_payload.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // Wrong bearer token
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/admin/import-history")
                .header(header::AUTHORIZATION, "Bearer wrong-token")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(valid_payload.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // Wrong auth scheme
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/admin/import-history")
                .header(header::AUTHORIZATION, format!("Basic {ADMIN_TOKEN}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(valid_payload.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // Valid bearer token imports and persists
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/admin/import-history")
                .header(header::AUTHORIZATION, format!("Bearer {ADMIN_TOKEN}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(valid_payload.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let stats: Value = serde_json::from_slice(&body_bytes(resp).await).expect("stats json");
    assert_eq!(stats["imported"], 1);
    assert_eq!(stats["skipped_non_music"], 1);
    assert_eq!(stats["duplicates"], 0);

    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM listens")
        .fetch_one(&h.pool)
        .await
        .unwrap();
    assert_eq!(count, 1);

    // Idempotent duplicate import
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/admin/import-history")
                .header(header::AUTHORIZATION, format!("Bearer {ADMIN_TOKEN}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(valid_payload))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let stats: Value = serde_json::from_slice(&body_bytes(resp).await).expect("stats json");
    assert_eq!(stats["imported"], 0);
    assert_eq!(stats["duplicates"], 1);

    // Malformed JSON -> 400 without leaking admin token
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/admin/import-history")
                .header(header::AUTHORIZATION, format!("Bearer {ADMIN_TOKEN}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{not valid json"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let err_body = body_string(resp).await;
    assert!(!err_body.contains(ADMIN_TOKEN));

    // Invalid timestamp -> 400 without leaking admin token
    let bad_ts = serde_json::json!([{
        "ts": "not-a-timestamp",
        "ms_played": 180000,
        "master_metadata_track_name": "Track",
        "master_metadata_album_artist_name": "Artist",
        "spotify_track_uri": "spotify:track:4uLU6hMCjMI75M1A2tKUQC"
    }])
    .to_string();
    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/admin/import-history")
                .header(header::AUTHORIZATION, format!("Bearer {ADMIN_TOKEN}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(bad_ts))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let err_body = body_string(resp).await;
    assert!(!err_body.contains(ADMIN_TOKEN));
}

#[tokio::test]
async fn import_history_rejects_unauthorized_before_reading_body() {
    use std::task::Poll;

    let h = setup_harness("import-preauth", false, None).await;
    let app = web_server::router(h.state.clone());

    for (case_label, auth_header, content_length) in [
        ("missing auth", None, None),
        ("wrong bearer", Some("Bearer wrong-token"), None),
        ("oversized missing auth", None, Some("100000000")),
        ("oversized wrong bearer", Some("Bearer wrong-token"), Some("100000000")),
    ] {
        let polls = Arc::new(AtomicUsize::new(0));
        let polls_clone = polls.clone();
        let body = Body::from_stream(futures_util::stream::poll_fn(move |_cx| {
            let count = polls_clone.fetch_add(1, Ordering::SeqCst);
            if count == 0 {
                Poll::Ready(Some(Ok::<_, std::io::Error>(axum::body::Bytes::from_static(
                    b"[]",
                ))))
            } else {
                Poll::Ready(None)
            }
        }));

        let mut builder = Request::builder()
            .method("POST")
            .uri("/admin/import-history")
            .header(header::CONTENT_TYPE, "application/json");
        if let Some(value) = auth_header {
            builder = builder.header(header::AUTHORIZATION, value);
        }
        if let Some(len) = content_length {
            builder = builder.header(header::CONTENT_LENGTH, len);
        }

        let resp = app.clone().oneshot(builder.body(body).unwrap()).await.unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::UNAUTHORIZED,
            "case {case_label}: expected 401 before body read"
        );
        assert_eq!(
            resp.headers().get(header::WWW_AUTHENTICATE).and_then(|v| v.to_str().ok()),
            Some("Bearer"),
            "case {case_label}: missing WWW-Authenticate: Bearer"
        );
        assert_eq!(
            polls.load(Ordering::SeqCst),
            0,
            "case {case_label}: request body stream was polled before Bearer auth!"
        );
    }

    let login_resp = app
        .oneshot(
            Request::builder()
                .uri("/admin/spotify/login")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(login_resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        login_resp
            .headers()
            .get(header::WWW_AUTHENTICATE)
            .and_then(|v| v.to_str().ok()),
        Some("Bearer")
    );
}

#[tokio::test]
async fn now_playing_is_public_and_omits_tokens() {
    let h = setup_harness("now-playing", true, None).await;
    sqlx::query(
        "INSERT INTO oauth_tokens (provider, access_token, refresh_token, expires_at) \
         VALUES ('spotify', ?, ?, '2099-01-01T00:00:00Z')",
    )
    .bind(ACCESS_TOKEN)
    .bind(REFRESH_TOKEN)
    .execute(&h.pool)
    .await
    .unwrap();

    let app = web_server::router(h.state.clone());

    // Initially empty -> 200 OK JSON null
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/now-playing")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let cc = resp
        .headers()
        .get(header::CACHE_CONTROL)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(cc.contains("no-store"), "expected no-store Cache-Control, got {cc:?}");
    assert_eq!(body_string(resp).await, "null");

    // Emit track metadata
    let ev = sample_event(
        "spotify:track:abc123",
        "Lueur Bleue",
        Some("https://open.spotify.com/track/abc123"),
    );
    h.current_tx.send_replace(Some(ev));

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/api/now-playing")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let raw = body_string(resp).await;
    assert!(!raw.contains(ADMIN_TOKEN));
    assert!(!raw.contains(CLIENT_SECRET));
    assert!(!raw.contains(ACCESS_TOKEN));
    assert!(!raw.contains(REFRESH_TOKEN));

    let parsed: Value = serde_json::from_str(&raw).expect("valid now-playing json");
    assert_eq!(parsed["title"], "Lueur Bleue");
    assert_eq!(parsed["artist"], "Nuits Sauvages");
    assert_eq!(parsed["mood"], "Nocturne");
    assert_eq!(parsed["bpm"], 122.5);
    assert_eq!(parsed["key_camelot"], "8A");
    assert_eq!(parsed["spotify_url"], "https://open.spotify.com/track/abc123");
    assert_eq!(parsed["cover_url"], "https://i.scdn.co/image/cover-test");
}

#[tokio::test]
async fn events_sse_streams_current_and_live_updates() {
    let h = setup_harness("sse", false, None).await;
    let first = sample_event("spotify:track:first", "Premier Titre", None);
    h.current_tx.send_replace(Some(first));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = web_server::router(h.state.clone());
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let client = reqwest::Client::new();
    let mut resp = client
        .get(format!("http://{addr}/api/events"))
        .send()
        .await
        .expect("connect to SSE");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let content_type = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_owned();
    assert!(
        content_type.starts_with("text/event-stream"),
        "unexpected SSE content-type: {content_type}"
    );

    let mut buffer = String::new();
    let first_found = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while let Some(chunk) = resp.chunk().await.expect("read SSE chunk") {
            buffer.push_str(&String::from_utf8_lossy(&chunk));
            if buffer.contains("Premier Titre") {
                return true;
            }
        }
        false
    })
    .await
    .expect("timeout waiting for initial SSE event");
    assert!(first_found, "did not receive initial event: {buffer}");

    let second = sample_event(
        "spotify:track:second",
        "Deuxième Titre",
        Some("https://open.spotify.com/track/second"),
    );
    h.current_tx.send_replace(Some(second.clone()));
    h.events_tx.send(second).expect("send live SSE event");

    let second_found = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while let Some(chunk) = resp.chunk().await.expect("read SSE chunk") {
            buffer.push_str(&String::from_utf8_lossy(&chunk));
            if buffer.contains("Deuxième Titre") {
                return true;
            }
        }
        false
    })
    .await
    .expect("timeout waiting for live SSE event");
    assert!(second_found, "did not receive live event: {buffer}");
    assert!(!buffer.contains(ADMIN_TOKEN));

    drop(resp);
    server.abort();
}

#[tokio::test]
async fn stream_routes_set_cloudflare_headers_and_block_path_traversal() {
    let h = setup_harness("stream", false, None).await;
    let app = web_server::router(h.state.clone());

    // Missing playlist & segment -> 404
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/stream/index.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/stream/seg_000001.ts")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    // Populate playlist, valid segments, and outside secret files
    let secret_payload = "TOP_SECRET_OUTSIDE_HLS_DIR";
    std::fs::write(h.hls_dir.parent().unwrap().join("secret"), secret_payload).unwrap();
    std::fs::write(h.hls_dir.parent().unwrap().join("secret.ts"), secret_payload).unwrap();
    std::fs::write(
        h.hls_dir.join("index.m3u8"),
        "#EXTM3U\n#EXT-X-VERSION:3\n#EXTINF:3.0,\nseg_000001.ts\n",
    )
    .unwrap();
    std::fs::write(h.hls_dir.join("seg_000001.ts"), b"ts-bytes").unwrap();
    std::fs::write(h.hls_dir.join("seg_000002.aac"), b"aac-bytes").unwrap();
    std::fs::write(h.hls_dir.join("seg_000003.m4s"), b"m4s-bytes").unwrap();

    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(
            h.hls_dir.parent().unwrap().join("secret.ts"),
            h.hls_dir.join("escape.ts"),
        )
        .unwrap();
    }

    // Playlist headers
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/stream/index.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers().get(header::CONTENT_TYPE).unwrap(),
        "application/vnd.apple.mpegurl"
    );
    assert_eq!(
        resp.headers().get(header::CACHE_CONTROL).unwrap(),
        "public, max-age=1, s-maxage=1"
    );
    assert!(body_string(resp).await.contains("seg_000001.ts"));

    // Segment headers
    for (path, expected_ct, expected_body) in [
        ("/stream/seg_000001.ts", "video/mp2t", b"ts-bytes".as_slice()),
        ("/stream/seg_000002.aac", "audio/aac", b"aac-bytes".as_slice()),
        (
            "/stream/seg_000003.m4s",
            "video/iso.segment",
            b"m4s-bytes".as_slice(),
        ),
    ] {
        let resp = app
            .clone()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "path {path}");
        assert_eq!(
            resp.headers().get(header::CONTENT_TYPE).unwrap(),
            expected_ct,
            "content-type for {path}"
        );
        assert_eq!(
            resp.headers().get(header::CACHE_CONTROL).unwrap(),
            "public, max-age=60, s-maxage=300, immutable",
            "cache-control for {path}"
        );
        assert_eq!(body_bytes(resp).await, expected_body);
    }

    // Traversal, hidden, disallowed extensions, and symlink escapes
    let blocked = [
        "/stream/../secret",
        "/stream/..%2Fsecret",
        "/stream/..%2Fsecret.ts",
        "/stream/bad.exe",
        "/stream/.hidden.ts",
        "/stream/sub%5Cseg_000001.ts",
        "/stream/foo..bar.ts",
        #[cfg(unix)]
        "/stream/escape.ts",
    ];
    for uri in blocked {
        let resp = app
            .clone()
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = resp.status();
        assert!(
            status == StatusCode::BAD_REQUEST || status == StatusCode::NOT_FOUND,
            "expected 400 or 404 for {uri}, got {status}"
        );
        let body = body_string(resp).await;
        assert!(
            !body.contains(secret_payload),
            "secret leaked via {uri}: {body}"
        );
    }
}

async fn spawn_mock_spotify_token_server() -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_clone = hits.clone();

    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let mut buf = vec![0u8; 4096];
            let n = socket.read(&mut buf).await.unwrap_or(0);
            let req_text = String::from_utf8_lossy(&buf[..n]).to_string();
            hits_clone.fetch_add(1, Ordering::SeqCst);

            let ok = req_text.starts_with("POST /api/token ")
                && req_text.contains("grant_type=authorization_code")
                && req_text.contains("code=valid-code-123")
                && req_text
                    .to_ascii_lowercase()
                    .contains("authorization: basic ");

            let (status_line, body) = if ok {
                (
                    "HTTP/1.1 200 OK",
                    serde_json::json!({
                        "access_token": ACCESS_TOKEN,
                        "token_type": "Bearer",
                        "expires_in": 3600,
                        "refresh_token": REFRESH_TOKEN,
                        "scope": "user-read-recently-played"
                    })
                    .to_string(),
                )
            } else {
                (
                    "HTTP/1.1 400 Bad Request",
                    "{\"error\":\"invalid_grant\"}".to_owned(),
                )
            };

            let response = format!(
                "{status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = socket.write_all(response.as_bytes()).await;
        }
    });

    (format!("http://{addr}"), hits, handle)
}

#[tokio::test]
async fn spotify_oauth_login_requires_auth_and_unconfigured_returns_503() {
    let h = setup_harness("oauth-unconf", false, None).await;
    let app = web_server::router(h.state);

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/admin/spotify/login")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/admin/spotify/login")
                .header(header::AUTHORIZATION, format!("Bearer {ADMIN_TOKEN}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn spotify_oauth_login_and_callback_flow() {
    let (mock_base, hits, server) = spawn_mock_spotify_token_server().await;
    let h = setup_harness("oauth", true, Some(mock_base.clone())).await;
    let app = web_server::router(h.state.clone());

    // Login without bearer -> 401
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/admin/spotify/login")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // Login with bearer -> 302 with authorize URL + scope + state
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/admin/spotify/login")
                .header(header::AUTHORIZATION, format!("Bearer {ADMIN_TOKEN}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FOUND);
    let location = resp
        .headers()
        .get(header::LOCATION)
        .expect("Location header")
        .to_str()
        .expect("utf-8 Location")
        .to_owned();
    assert!(location.starts_with(&format!("{mock_base}/authorize?")));
    let parsed_url = url::Url::parse(&location).expect("valid authorize URL");
    let query: std::collections::HashMap<_, _> = parsed_url.query_pairs().into_owned().collect();
    assert_eq!(query.get("response_type").map(String::as_str), Some("code"));
    assert_eq!(query.get("client_id").map(String::as_str), Some(CLIENT_ID));
    assert_eq!(
        query.get("scope").map(String::as_str),
        Some("user-read-recently-played")
    );
    assert_eq!(
        query.get("redirect_uri").map(String::as_str),
        Some(REDIRECT_URI)
    );
    let oauth_state = query.get("state").expect("state param").clone();
    assert!(oauth_state.len() >= 32, "state token should be high entropy");

    // Missing state -> 401
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/admin/spotify/callback?code=valid-code-123")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // Invalid state -> 401
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/admin/spotify/callback?code=valid-code-123&state=invalid-state")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

    // Valid callback exchanges code and stores tokens without leaking secrets
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/admin/spotify/callback?code=valid-code-123&state={oauth_state}"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let confirm_body = body_string(resp).await;
    assert!(!confirm_body.contains(ACCESS_TOKEN));
    assert!(!confirm_body.contains(REFRESH_TOKEN));
    assert!(!confirm_body.contains(CLIENT_SECRET));
    assert!(!confirm_body.contains(ADMIN_TOKEN));
    assert!(!confirm_body.contains("valid-code-123"));

    let row: (String, String, String) = sqlx::query_as(
        "SELECT access_token, refresh_token, expires_at FROM oauth_tokens WHERE provider = 'spotify'",
    )
    .fetch_one(&h.pool)
    .await
    .expect("oauth_tokens row saved");
    assert_eq!(row.0, ACCESS_TOKEN);
    assert_eq!(row.1, REFRESH_TOKEN);
    assert!(chrono::DateTime::parse_from_rfc3339(&row.2).is_ok());

    // Replayed state -> 401 and mock server not called again
    let resp = app
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/admin/spotify/callback?code=valid-code-123&state={oauth_state}"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(hits.load(Ordering::SeqCst), 1);

    server.abort();
}

#[tokio::test]
async fn root_and_static_assets_serve_player_ui() {
    let h = setup_harness("ui", false, None).await;
    let app = web_server::router(h.state);

    let resp = app
        .clone()
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let ct = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    assert!(ct.contains("text/html"), "unexpected root content-type: {ct}");
    let html = body_string(resp).await;
    assert!(html.contains("Ouvrir sur Spotify"));
    assert!(html.contains("hls.js"));
    assert!(html.contains("EN DIRECT"));
    assert!(html.contains("/app.js"));
    assert!(html.contains("/style.css"));

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/app.js")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let js = body_string(resp).await;
    assert!(js.contains("EventSource"));
    assert!(js.contains("/api/now-playing"));
    assert!(js.contains("https://open.spotify.com/"));
    assert!(js.contains("textContent"));
    assert!(!js.contains("innerHTML"));

    let resp = app
        .oneshot(
            Request::builder()
                .uri("/style.css")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let css = body_string(resp).await;
    assert!(!css.trim().is_empty());
}

#[cfg(unix)]
#[test]
fn binary_exits_gracefully_on_sigterm() {
    use std::io::{BufRead, BufReader};
    use std::process::{Child, Command, Stdio};
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    struct ChildGuard(Option<Child>);
    impl Drop for ChildGuard {
        fn drop(&mut self) {
            if let Some(mut child) = self.0.take() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }

    let dir = std::env::temp_dir().join(format!("spotify_radio_sigterm_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create temp dir");

    let mut child = Command::new(env!("CARGO_BIN_EXE_spotify-radio"))
        .env("BIND_ADDR", "127.0.0.1:0")
        .env("DATABASE_URL", "sqlite::memory:")
        .env("ADMIN_TOKEN", "sigterm-test-token")
        .env("LOCAL_MUSIC_DIR", dir.join("music"))
        .env("HLS_DIR", dir.join("hls"))
        .env("CACHE_DIR", dir.join("cache"))
        .env("RUST_LOG", "info")
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn spotify-radio binary");

    let pid = child.id();
    let stdout = child.stdout.take().expect("capture stdout");
    let mut guard = ChildGuard(Some(child));

    let (line_tx, line_rx) = mpsc::channel();
    let reader_handle = std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if line_tx.send(line).is_err() {
                break;
            }
        }
    });

    let deadline = Instant::now() + Duration::from_secs(10);
    let mut listening = false;
    while Instant::now() < deadline {
        let wait = deadline.saturating_duration_since(Instant::now());
        match line_rx.recv_timeout(wait) {
            Ok(line) if line.contains("spotify-radio web server listening") => {
                listening = true;
                break;
            }
            Ok(_) => continue,
            Err(_) => break,
        }
    }
    assert!(listening, "server did not log listening message before timeout");

    let kill_status = Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status()
        .expect("invoke kill -TERM");
    assert!(kill_status.success(), "failed to send SIGTERM");

    let wait_deadline = Instant::now() + Duration::from_secs(10);
    let exit_status = loop {
        if let Some(status) = guard
            .0
            .as_mut()
            .expect("child present")
            .try_wait()
            .expect("try_wait child")
        {
            guard.0.take();
            break status;
        }
        assert!(
            Instant::now() < wait_deadline,
            "spotify-radio did not exit promptly after SIGTERM"
        );
        std::thread::sleep(Duration::from_millis(25));
    };

    let mut saw_shutdown = false;
    while let Ok(line) = line_rx.recv_timeout(Duration::from_millis(200)) {
        if line.contains("shutting down spotify-radio") {
            saw_shutdown = true;
        }
    }
    let _ = reader_handle.join();
    let _ = std::fs::remove_dir_all(&dir);

    assert!(
        exit_status.success(),
        "expected graceful exit 0 on SIGTERM, got {exit_status}"
    );
    assert!(
        saw_shutdown,
        "expected graceful shutdown log line on SIGTERM"
    );
}

#[tokio::test]
async fn missing_tracks_requires_auth_and_lists_unresolved_by_listen_count() {
    let dir = TempDirGuard::new("missing_tracks");
    let pool = db::init_pool("sqlite::memory:").await.expect("init db");
    let (events_tx, _) = broadcast::channel(8);
    let (_current_tx, current_rx) = watch::channel(None);
    let broadcaster = BroadcasterHandle::from_channels(dir.path().to_path_buf(), events_tx, current_rx);
    let state = AppState::new(
        pool.clone(),
        test_config(dir.path(), false),
        broadcaster,
        PathBuf::from("web"),
    );
    let app = web_server::router(state);

    // Seed resolved track (must be excluded), missing track with 1 listen, and missing track with 3 listens.
    sqlx::query(
        "INSERT INTO tracks (track_key, title, artist, source_kind, source_ref) \
         VALUES ('local:1', 'Has Audio', 'Local Artist', 'local', '/app/music/a.flac')",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO tracks (track_key, title, artist, spotify_url) \
         VALUES ('spotify:track:low', 'Low Plays', 'Artist A', 'https://open.spotify.com/track/low')",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO tracks (track_key, title, artist, spotify_url) \
         VALUES ('spotify:track:high', 'High Plays', 'Artist B', 'https://open.spotify.com/track/high')",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO listens (played_at, track_key, ms_played) VALUES ('2027-01-01T10:00:00Z', 'spotify:track:low', 180000)")
        .execute(&pool)
        .await
        .unwrap();
    for i in 0..3 {
        sqlx::query("INSERT INTO listens (played_at, track_key, ms_played) VALUES (?, 'spotify:track:high', 180000)")
            .bind(format!("2027-01-01T11:0{i}:00Z"))
            .execute(&pool)
            .await
            .unwrap();
    }

    // Unauthenticated request must return 401.
    let unauth_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/admin/missing-tracks")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth_resp.status(), StatusCode::UNAUTHORIZED);

    // Authenticated request returns unresolved tracks ordered by listen count desc.
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/admin/missing-tracks")
                .header(header::AUTHORIZATION, format!("Bearer {ADMIN_TOKEN}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["count"], 2);
    assert_eq!(json["tracks"][0]["track_key"], "spotify:track:high");
    assert_eq!(json["tracks"][0]["listen_count"], 3);
    assert_eq!(
        json["tracks"][0]["suggested_filename"],
        "Artist B - High Plays"
    );
    assert_eq!(json["tracks"][1]["track_key"], "spotify:track:low");
    assert_eq!(json["tracks"][1]["listen_count"], 1);
}

