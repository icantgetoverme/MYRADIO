use std::sync::{Arc, Mutex};

use chrono::{Duration, SecondsFormat, Utc};
use spotify_radio::config::Config;
use spotify_radio::db;
use spotify_radio::spotify_sync::importer::{import_history_json, ImportStats};
use spotify_radio::spotify_sync::poller::{ingest_recently_played_json, poll_once};
use spotify_radio::spotify_sync::SyncError;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

fn test_config(client_id: Option<&str>, client_secret: Option<&str>) -> Config {
    Config {
        bind_addr: "127.0.0.1:0".to_owned(),
        database_url: "sqlite::memory:".to_owned(),
        admin_token: "test-admin".to_owned(),
        local_music_dir: "./music".to_owned(),
        hls_dir: "./hls".to_owned(),
        hls_bitrate: "320k".to_owned(),
        cache_dir: "./cache".to_owned(),
        cache_max_mb: 64,
        spotify_client_id: client_id.map(str::to_owned),
        spotify_client_secret: client_secret.map(str::to_owned),
        spotify_redirect_uri: None,
        lastfm_api_key: None,
        acoustid_api_key: None,
        jamendo_client_id: None,
        audius_trending_enabled: false,
        audius_genres: Vec::new(),
    }
}

#[derive(Debug, Clone)]
struct RecordedRequest {
    method: String,
    path: String,
    authorization: Option<String>,
    body: String,
}

#[derive(Debug, Clone)]
struct MockResponse {
    status: u16,
    reason: &'static str,
    body: String,
}

impl MockResponse {
    fn json(status: u16, reason: &'static str, body: impl Into<String>) -> Self {
        Self {
            status,
            reason,
            body: body.into(),
        }
    }
}

async fn spawn_mock_server<F>(handler: F) -> (String, Arc<Mutex<Vec<RecordedRequest>>>)
where
    F: Fn(&RecordedRequest) -> MockResponse + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock server");
    let addr = listener.local_addr().expect("mock server addr");
    let requests = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&requests);
    let handler = Arc::new(handler);

    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let recorded = Arc::clone(&recorded);
            let handler = Arc::clone(&handler);
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let header_end = loop {
                    let n = match socket.read(&mut tmp).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break pos + 4;
                    }
                };

                let header_text = String::from_utf8_lossy(&buf[..header_end]).to_string();
                let mut lines = header_text.split("\r\n");
                let request_line = lines.next().unwrap_or_default();
                let mut parts = request_line.split_whitespace();
                let method = parts.next().unwrap_or_default().to_owned();
                let path = parts.next().unwrap_or_default().to_owned();

                let mut content_length = 0usize;
                let mut authorization = None;
                for line in lines {
                    if let Some((name, val)) = line.split_once(':') {
                        let name_lower = name.trim().to_ascii_lowercase();
                        let val_trimmed = val.trim();
                        if name_lower == "content-length" {
                            content_length = val_trimmed.parse().unwrap_or(0);
                        } else if name_lower == "authorization" {
                            authorization = Some(val_trimmed.to_owned());
                        }
                    }
                }

                while buf.len() < header_end + content_length {
                    let n = match socket.read(&mut tmp).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => n,
                    };
                    buf.extend_from_slice(&tmp[..n]);
                }

                let body =
                    String::from_utf8_lossy(&buf[header_end..buf.len().min(header_end + content_length)])
                        .to_string();
                let req = RecordedRequest {
                    method,
                    path,
                    authorization,
                    body,
                };
                recorded.lock().expect("lock requests").push(req.clone());
                let resp = handler(&req);
                let raw = format!(
                    "HTTP/1.1 {} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    resp.status,
                    resp.reason,
                    resp.body.len(),
                    resp.body
                );
                let _ = socket.write_all(raw.as_bytes()).await;
            });
        }
    });

    (format!("http://{addr}"), requests)
}

#[tokio::test]
async fn import_history_json_filters_non_music_keeps_short_skips_and_deduplicates() {
    let pool = db::init_pool("sqlite::memory:").await.expect("init db");

    let json = r#"[
        {
            "ts": "2026-12-01T10:00:00Z",
            "ms_played": 210000,
            "master_metadata_track_name": "First Track",
            "master_metadata_album_artist_name": "Artist One",
            "master_metadata_album_album_name": "Album One",
            "spotify_track_uri": "spotify:track:trackOne123",
            "reason_end": "trackdone",
            "skipped": false
        },
        {
            "ts": "2026-12-01T12:05:00+02:00",
            "ms_played": 185000,
            "master_metadata_track_name": "Second Track",
            "master_metadata_album_artist_name": "Artist Two",
            "master_metadata_album_album_name": "Album Two",
            "spotify_track_uri": "spotify:track:trackTwo456",
            "reason_end": "trackdone",
            "skipped": null
        },
        {
            "ts": "2026-12-01T11:00:00Z",
            "ms_played": 1800000,
            "master_metadata_track_name": null,
            "master_metadata_album_artist_name": null,
            "master_metadata_album_album_name": null,
            "spotify_track_uri": null,
            "episode_name": "Podcast Ep 1",
            "spotify_episode_uri": "spotify:episode:ep123",
            "reason_end": "trackdone",
            "skipped": false
        },
        {
            "ts": "2026-12-01T11:30:00Z",
            "ms_played": 3500,
            "master_metadata_track_name": "Skipped Track",
            "master_metadata_album_artist_name": "Artist Three",
            "master_metadata_album_album_name": "Album Three",
            "spotify_track_uri": "spotify:track:trackSkip789",
            "reason_end": "fwdbtn",
            "skipped": false
        },
        {
            "ts": "2026-12-01T10:00:00Z",
            "ms_played": 210000,
            "master_metadata_track_name": "First Track",
            "master_metadata_album_artist_name": "Artist One",
            "master_metadata_album_album_name": "Album One",
            "spotify_track_uri": "spotify:track:trackOne123",
            "reason_end": "trackdone",
            "skipped": false
        }
    ]"#;

    let stats = import_history_json(&pool, json.as_bytes())
        .await
        .expect("import should succeed");
    assert_eq!(
        stats,
        ImportStats {
            imported: 3,
            skipped_non_music: 1,
            duplicates: 1,
        }
    );

    let listens: Vec<(String, String, i64, Option<String>, i64)> = sqlx::query_as(
        "SELECT played_at, track_key, ms_played, reason_end, skipped FROM listens ORDER BY played_at",
    )
    .fetch_all(&pool)
    .await
    .expect("query listens");

    assert_eq!(listens.len(), 3);
    assert_eq!(
        listens[0],
        (
            "2026-12-01T10:00:00Z".to_owned(),
            "spotify:track:trackOne123".to_owned(),
            210_000,
            Some("trackdone".to_owned()),
            0,
        )
    );
    assert_eq!(
        listens[1],
        (
            "2026-12-01T10:05:00Z".to_owned(),
            "spotify:track:trackTwo456".to_owned(),
            185_000,
            Some("trackdone".to_owned()),
            0,
        )
    );
    assert_eq!(
        listens[2],
        (
            "2026-12-01T11:30:00Z".to_owned(),
            "spotify:track:trackSkip789".to_owned(),
            3_500,
            Some("fwdbtn".to_owned()),
            1,
        )
    );

    #[derive(Debug, PartialEq, Eq, sqlx::FromRow)]
    struct TrackSummary {
        track_key: String,
        title: String,
        artist: String,
        album: Option<String>,
        spotify_uri: Option<String>,
        spotify_url: Option<String>,
    }

    let tracks: Vec<TrackSummary> = sqlx::query_as(
        "SELECT track_key, title, artist, album, spotify_uri, spotify_url FROM tracks ORDER BY track_key",
    )
    .fetch_all(&pool)
    .await
    .expect("query tracks");
    assert_eq!(tracks.len(), 3);
    assert_eq!(
        tracks[0],
        TrackSummary {
            track_key: "spotify:track:trackOne123".to_owned(),
            title: "First Track".to_owned(),
            artist: "Artist One".to_owned(),
            album: Some("Album One".to_owned()),
            spotify_uri: Some("spotify:track:trackOne123".to_owned()),
            spotify_url: Some("https://open.spotify.com/track/trackOne123".to_owned()),
        }
    );
    assert_eq!(
        tracks[1].spotify_url.as_deref(),
        Some("https://open.spotify.com/track/trackSkip789")
    );
    assert_eq!(
        tracks[2].spotify_url.as_deref(),
        Some("https://open.spotify.com/track/trackTwo456")
    );

    let reimport = import_history_json(&pool, json.as_bytes())
        .await
        .expect("re-import should succeed");
    assert_eq!(
        reimport,
        ImportStats {
            imported: 0,
            skipped_non_music: 1,
            duplicates: 4,
        }
    );
}

#[tokio::test]
async fn import_history_json_handles_invalid_entries_and_explicit_skip_flag() {
    let pool = db::init_pool("sqlite::memory:").await.expect("init db");

    let json = r#"[
        {
            "ts": "2026-12-02T01:00:00Z",
            "ms_played": 120000,
            "master_metadata_track_name": "No Artist",
            "master_metadata_album_artist_name": "   ",
            "spotify_track_uri": "spotify:track:noArtist1"
        },
        {
            "ts": "2026-12-02T01:05:00Z",
            "ms_played": 120000,
            "master_metadata_track_name": "Missing URI",
            "master_metadata_album_artist_name": "Artist",
            "spotify_track_uri": null
        },
        {
            "ts": "2026-12-02T01:10:00Z",
            "ms_played": 120000,
            "master_metadata_track_name": "Episode URI",
            "master_metadata_album_artist_name": "Host",
            "spotify_track_uri": "spotify:episode:notATrack"
        },
        {
            "ts": "2026-12-02T01:15:00Z",
            "ms_played": 120000,
            "master_metadata_track_name": "Local File",
            "master_metadata_album_artist_name": "Someone",
            "spotify_track_uri": "spotify:local:Someone:Album:Local+File:120"
        },
        {
            "ts": "2026-12-02T01:20:00Z",
            "ms_played": 120000,
            "master_metadata_track_name": "Explicit Skip",
            "master_metadata_album_artist_name": "Artist",
            "spotify_track_uri": "spotify:track:explicitSkip",
            "skipped": true
        }
    ]"#;

    let stats = import_history_json(&pool, json.as_bytes())
        .await
        .expect("import should succeed");
    assert_eq!(
        stats,
        ImportStats {
            imported: 1,
            skipped_non_music: 4,
            duplicates: 0,
        }
    );

    let (skipped,): (i64,) = sqlx::query_as("SELECT skipped FROM listens WHERE track_key = ?")
        .bind("spotify:track:explicitSkip")
        .fetch_one(&pool)
        .await
        .expect("query skipped flag");
    assert_eq!(skipped, 1);
}

#[tokio::test]
async fn import_history_json_preserves_existing_richer_track_metadata() {
    let pool = db::init_pool("sqlite::memory:").await.expect("init db");

    sqlx::query(
        "INSERT INTO tracks (track_key, title, artist, album, duration_ms, isrc, spotify_uri, spotify_url, cover_url, source_kind, source_ref) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind("spotify:track:rich1")
    .bind("Rich Title")
    .bind("Rich Artist")
    .bind("Rich Album")
    .bind(245_000_i64)
    .bind("USXYZ9999999")
    .bind("spotify:track:rich1")
    .bind("https://open.spotify.com/track/rich1")
    .bind("https://i.scdn.co/image/cover1")
    .bind("local")
    .bind("/music/rich1.flac")
    .execute(&pool)
    .await
    .expect("seed track");

    let json = r#"[
        {
            "ts": "2026-12-03T08:00:00Z",
            "ms_played": 245000,
            "master_metadata_track_name": "Older Name",
            "master_metadata_album_artist_name": "Older Artist",
            "master_metadata_album_album_name": "Older Album",
            "spotify_track_uri": "spotify:track:rich1",
            "reason_end": "trackdone"
        }
    ]"#;

    let stats = import_history_json(&pool, json.as_bytes())
        .await
        .expect("import should succeed");
    assert_eq!(stats.imported, 1);

    #[derive(Debug, PartialEq, Eq, sqlx::FromRow)]
    struct TrackMetadata {
        title: String,
        artist: String,
        album: Option<String>,
        duration_ms: Option<i64>,
        isrc: Option<String>,
        cover_url: Option<String>,
        source_kind: Option<String>,
        source_ref: Option<String>,
    }

    let row: TrackMetadata = sqlx::query_as(
        "SELECT title, artist, album, duration_ms, isrc, cover_url, source_kind, source_ref FROM tracks WHERE track_key = ?",
    )
    .bind("spotify:track:rich1")
    .fetch_one(&pool)
    .await
    .expect("fetch track");

    assert_eq!(
        row,
        TrackMetadata {
            title: "Rich Title".to_owned(),
            artist: "Rich Artist".to_owned(),
            album: Some("Rich Album".to_owned()),
            duration_ms: Some(245_000),
            isrc: Some("USXYZ9999999".to_owned()),
            cover_url: Some("https://i.scdn.co/image/cover1".to_owned()),
            source_kind: Some("local".to_owned()),
            source_ref: Some("/music/rich1.flac".to_owned()),
        }
    );
}

#[tokio::test]
async fn import_history_json_rejects_invalid_json_and_invalid_timestamp() {
    let pool = db::init_pool("sqlite::memory:").await.expect("init db");

    let err = import_history_json(&pool, b"not json").await.unwrap_err();
    assert!(matches!(err, SyncError::Json(_)));

    let bad_ts = r#"[
        {
            "ts": "not-a-timestamp",
            "ms_played": 180000,
            "master_metadata_track_name": "Track",
            "master_metadata_album_artist_name": "Artist",
            "spotify_track_uri": "spotify:track:badts1"
        }
    ]"#;
    let err = import_history_json(&pool, bad_ts.as_bytes())
        .await
        .unwrap_err();
    assert!(matches!(err, SyncError::InvalidTimestamp(_, _)));
}

#[tokio::test]
async fn importer_and_poller_deduplicate_same_play() {
    let pool = db::init_pool("sqlite::memory:").await.expect("init db");

    let history = r#"[
        {
            "ts": "2026-12-30T12:00:00Z",
            "ms_played": 200000,
            "master_metadata_track_name": "Shared Track",
            "master_metadata_album_artist_name": "Shared Artist",
            "master_metadata_album_album_name": "Shared Album",
            "spotify_track_uri": "spotify:track:shared123"
        }
    ]"#;
    let imported = import_history_json(&pool, history.as_bytes())
        .await
        .expect("history import");
    assert_eq!(imported.imported, 1);

    let recent = r#"{
        "items": [
            {
                "played_at": "2026-12-30T12:00:00.000Z",
                "track": {
                    "uri": "spotify:track:shared123",
                    "name": "Shared Track",
                    "duration_ms": 200000,
                    "artists": [{"name": "Shared Artist"}],
                    "album": {
                        "name": "Shared Album",
                        "images": [{"url": "https://i.scdn.co/image/shared"}]
                    },
                    "external_ids": {"isrc": "USAAA0000001"}
                }
            }
        ]
    }"#;
    let stats = ingest_recently_played_json(&pool, recent.as_bytes())
        .await
        .expect("recent ingest");
    assert_eq!(
        stats,
        ImportStats {
            imported: 0,
            skipped_non_music: 0,
            duplicates: 1,
        }
    );

    let (duration_ms, isrc, cover_url): (Option<i64>, Option<String>, Option<String>) =
        sqlx::query_as("SELECT duration_ms, isrc, cover_url FROM tracks WHERE track_key = ?")
            .bind("spotify:track:shared123")
            .fetch_one(&pool)
            .await
            .expect("query enriched track");
    assert_eq!(duration_ms, Some(200_000));
    assert_eq!(isrc.as_deref(), Some("USAAA0000001"));
    assert_eq!(cover_url.as_deref(), Some("https://i.scdn.co/image/shared"));
}

#[tokio::test]
async fn poller_noops_without_oauth_token() {
    let pool = db::init_pool("sqlite::memory:").await.expect("init db");
    let (base_url, requests) = spawn_mock_server(|_| {
        MockResponse::json(500, "Internal Server Error", r#"{"error":"unexpected"}"#)
    })
    .await;
    let client = reqwest::Client::new();
    let cfg = test_config(Some("cid"), Some("csecret"));

    let stats = poll_once(&pool, &client, &base_url, &base_url, &cfg)
        .await
        .expect("poll should noop without token");
    assert_eq!(stats, ImportStats::default());
    assert!(requests.lock().expect("lock").is_empty());
}

#[tokio::test]
async fn poller_refreshes_expired_token_and_ingests_recently_played() {
    let pool = db::init_pool("sqlite::memory:").await.expect("init db");
    let expired_at = (Utc::now() - Duration::minutes(5)).to_rfc3339_opts(SecondsFormat::Secs, true);
    sqlx::query(
        "INSERT INTO oauth_tokens (provider, access_token, refresh_token, expires_at) VALUES (?, ?, ?, ?)",
    )
    .bind("spotify")
    .bind("old-access")
    .bind("old-refresh")
    .bind(&expired_at)
    .execute(&pool)
    .await
    .expect("seed expired token");

    let (base_url, requests) = spawn_mock_server(|req| {
        if req.method == "POST" && req.path == "/api/token" {
            return MockResponse::json(
                200,
                "OK",
                r#"{"access_token":"new-access","refresh_token":"new-refresh","expires_in":3600}"#,
            );
        }
        if req.method == "GET" && req.path == "/v1/me/player/recently-played?limit=50" {
            if req.authorization.as_deref() == Some("Bearer new-access") {
                return MockResponse::json(
                    200,
                    "OK",
                    r#"{
                        "items": [
                            {
                                "played_at": "2026-12-30T18:00:00Z",
                                "track": {
                                    "uri": "spotify:track:liveTrack1",
                                    "name": "Live Track",
                                    "duration_ms": 195000,
                                    "artists": [{"name": "Live Artist"}, {"name": "Guest"}],
                                    "album": {
                                        "name": "Live Album",
                                        "images": [{"url": "https://i.scdn.co/image/live1"}]
                                    },
                                    "external_ids": {"isrc": "USLIVE000001"}
                                }
                            },
                            {
                                "played_at": "2026-12-30T18:10:00Z",
                                "track": null
                            }
                        ]
                    }"#,
                );
            }
            return MockResponse::json(401, "Unauthorized", r#"{"error":"unauthorized"}"#);
        }
        MockResponse::json(404, "Not Found", r#"{"error":"not found"}"#)
    })
    .await;

    let client = reqwest::Client::new();
    let cfg = test_config(Some("cid"), Some("csecret"));

    let stats = poll_once(&pool, &client, &base_url, &base_url, &cfg)
        .await
        .expect("poll should refresh and ingest");
    assert_eq!(
        stats,
        ImportStats {
            imported: 1,
            skipped_non_music: 1,
            duplicates: 0,
        }
    );

    let (access, refresh, expires_at): (String, String, String) = sqlx::query_as(
        "SELECT access_token, refresh_token, expires_at FROM oauth_tokens WHERE provider = 'spotify'",
    )
    .fetch_one(&pool)
    .await
    .expect("read refreshed token");
    assert_eq!(access, "new-access");
    assert_eq!(refresh, "new-refresh");
    let parsed_exp = chrono::DateTime::parse_from_rfc3339(&expires_at).expect("parse expires_at");
    assert!(parsed_exp > Utc::now());

    {
        let reqs = requests.lock().expect("lock");
        assert_eq!(reqs.len(), 2);
        assert_eq!(reqs[0].path, "/api/token");
        assert!(reqs[0].authorization.as_deref().unwrap_or_default().starts_with("Basic "));
        assert!(reqs[0].body.contains("grant_type=refresh_token"));
        assert!(reqs[0].body.contains("refresh_token=old-refresh"));
        assert_eq!(reqs[1].path, "/v1/me/player/recently-played?limit=50");
        assert_eq!(reqs[1].authorization.as_deref(), Some("Bearer new-access"));
    }

    let (spotify_url, isrc, cover_url, duration_ms): (
        Option<String>,
        Option<String>,
        Option<String>,
        Option<i64>,
    ) = sqlx::query_as(
        "SELECT spotify_url, isrc, cover_url, duration_ms FROM tracks WHERE track_key = ?",
    )
    .bind("spotify:track:liveTrack1")
    .fetch_one(&pool)
    .await
    .expect("query track");
    assert_eq!(
        spotify_url.as_deref(),
        Some("https://open.spotify.com/track/liveTrack1")
    );
    assert_eq!(isrc.as_deref(), Some("USLIVE000001"));
    assert_eq!(cover_url.as_deref(), Some("https://i.scdn.co/image/live1"));
    assert_eq!(duration_ms, Some(195_000));

    // Second poll uses cached fresh token without calling /api/token again.
    let stats2 = poll_once(&pool, &client, &base_url, &base_url, &cfg)
        .await
        .expect("second poll");
    assert_eq!(
        stats2,
        ImportStats {
            imported: 0,
            skipped_non_music: 1,
            duplicates: 1,
        }
    );
    assert_eq!(requests.lock().expect("lock").len(), 3);
}

#[tokio::test]
async fn poller_retries_once_on_401_and_preserves_refresh_token_when_omitted() {
    let pool = db::init_pool("sqlite::memory:").await.expect("init db");
    let future_at = (Utc::now() + Duration::hours(1)).to_rfc3339_opts(SecondsFormat::Secs, true);
    sqlx::query(
        "INSERT INTO oauth_tokens (provider, access_token, refresh_token, expires_at) VALUES (?, ?, ?, ?)",
    )
    .bind("spotify")
    .bind("stale-access")
    .bind("keep-this-refresh")
    .bind(&future_at)
    .execute(&pool)
    .await
    .expect("seed token");

    let (base_url, requests) = spawn_mock_server(|req| {
        if req.method == "POST" && req.path == "/api/token" {
            return MockResponse::json(
                200,
                "OK",
                r#"{"access_token":"refreshed-access","expires_in":3600}"#,
            );
        }
        if req.method == "GET" && req.path == "/v1/me/player/recently-played?limit=50" {
            if req.authorization.as_deref() == Some("Bearer refreshed-access") {
                return MockResponse::json(
                    200,
                    "OK",
                    r#"{
                        "items": [
                            {
                                "played_at": "2026-12-30T19:00:00Z",
                                "track": {
                                    "uri": "spotify:track:retryTrack1",
                                    "name": "Retry Track",
                                    "duration_ms": 20000,
                                    "artists": [{"name": "Short Interlude"}],
                                    "album": {"name": "Album", "images": []}
                                }
                            }
                        ]
                    }"#,
                );
            }
            return MockResponse::json(401, "Unauthorized", r#"{"error":"expired"}"#);
        }
        MockResponse::json(404, "Not Found", r#"{}"#)
    })
    .await;

    let client = reqwest::Client::new();
    let cfg = test_config(Some("cid"), Some("csecret"));

    let stats = poll_once(&pool, &client, &base_url, &base_url, &cfg)
        .await
        .expect("poll should retry after 401");
    assert_eq!(stats.imported, 1);

    // Short interlude returned by recently-played must not be flagged as skipped.
    let (skipped,): (i64,) = sqlx::query_as("SELECT skipped FROM listens WHERE track_key = ?")
        .bind("spotify:track:retryTrack1")
        .fetch_one(&pool)
        .await
        .expect("query listen");
    assert_eq!(skipped, 0);

    let (access, refresh): (String, String) = sqlx::query_as(
        "SELECT access_token, refresh_token FROM oauth_tokens WHERE provider = 'spotify'",
    )
    .fetch_one(&pool)
    .await
    .expect("read token");
    assert_eq!(access, "refreshed-access");
    assert_eq!(refresh, "keep-this-refresh");
    assert_eq!(requests.lock().expect("lock").len(), 3);
}

#[tokio::test]
async fn poller_errors_cleanly_on_missing_credentials_for_expired_token() {
    let pool = db::init_pool("sqlite::memory:").await.expect("init db");
    let expired_at = (Utc::now() - Duration::minutes(5)).to_rfc3339_opts(SecondsFormat::Secs, true);
    sqlx::query(
        "INSERT INTO oauth_tokens (provider, access_token, refresh_token, expires_at) VALUES (?, ?, ?, ?)",
    )
    .bind("spotify")
    .bind("old-access")
    .bind("old-refresh")
    .bind(&expired_at)
    .execute(&pool)
    .await
    .expect("seed expired token");

    let client = reqwest::Client::new();
    let cfg = test_config(None, None);

    let err = poll_once(&pool, &client, "http://127.0.0.1:9", "http://127.0.0.1:9", &cfg)
        .await
        .unwrap_err();
    assert!(matches!(err, SyncError::MissingSpotifyCredentials));
}
