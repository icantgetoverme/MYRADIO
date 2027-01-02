use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use axum::extract::{Path as AxumPath, Query};
use axum::http::{header, StatusCode};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use serde_json::json;
use spotify_radio::audio_sources::audius::AudiusSource;
use spotify_radio::audio_sources::catalog::sync_catalog_once;
use spotify_radio::audio_sources::jamendo::JamendoSource;
use spotify_radio::audio_sources::local::{scan_local_library, LocalLibrarySource};
use spotify_radio::audio_sources::AudioSource;
use spotify_radio::config::{Config, ConfigError};
use spotify_radio::db;
use spotify_radio::radio_brain::{selector, CandidateTrack};
use tokio::net::TcpListener;

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn new(prefix: &str) -> Self {
        let seq = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "spotify-radio-catalog-{prefix}-{}-{seq}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn write_tiny_wav(path: &std::path::Path) {
    // Valid 44-byte WAV header + 2 stereo PCM16 frames (8 bytes).
    let mut bytes = Vec::with_capacity(52);
    bytes.extend_from_slice(b"RIFF");
    bytes.extend_from_slice(&44u32.to_le_bytes());
    bytes.extend_from_slice(b"WAVEfmt ");
    bytes.extend_from_slice(&16u32.to_le_bytes());
    bytes.extend_from_slice(&1u16.to_le_bytes()); // PCM
    bytes.extend_from_slice(&2u16.to_le_bytes()); // stereo
    bytes.extend_from_slice(&44_100u32.to_le_bytes());
    bytes.extend_from_slice(&(44_100u32 * 4).to_le_bytes());
    bytes.extend_from_slice(&4u16.to_le_bytes());
    bytes.extend_from_slice(&16u16.to_le_bytes());
    bytes.extend_from_slice(b"data");
    bytes.extend_from_slice(&8u32.to_le_bytes());
    bytes.extend_from_slice(&[0u8; 8]);
    fs::write(path, bytes).expect("write wav");
}

async fn spawn_mock(app: Router) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}")
}

#[test]
fn config_defaults_hls_bitrate_to_320k_and_validates_overrides() {
    let base = Config::from_lookup(|k| (k == "ADMIN_TOKEN").then(|| "tok".to_owned()))
        .expect("default config");
    assert_eq!(base.hls_bitrate, "320k");
    assert!(!base.audius_trending_enabled);
    assert_eq!(
        base.audius_genres,
        vec!["Hip-Hop/Rap", "Electronic", "Lo-Fi"]
    );
    assert_eq!(base.jamendo_client_id, None);

    let custom = Config::from_lookup(|k| match k {
        "ADMIN_TOKEN" => Some("tok".to_owned()),
        "HLS_BITRATE" => Some("256K".to_owned()),
        "AUDIUS_TRENDING_ENABLED" => Some("true".to_owned()),
        "AUDIUS_GENRES" => Some("Electronic, Trap , ".to_owned()),
        "JAMENDO_CLIENT_ID" => Some("jam-secret-id".to_owned()),
        _ => None,
    })
    .expect("custom config");
    assert_eq!(custom.hls_bitrate, "256k");
    assert!(custom.audius_trending_enabled);
    assert_eq!(custom.audius_genres, vec!["Electronic", "Trap"]);
    assert_eq!(custom.jamendo_client_id.as_deref(), Some("jam-secret-id"));
    assert!(!format!("{custom:?}").contains("jam-secret-id"));

    let bad_bool = Config::from_lookup(|k| match k {
        "ADMIN_TOKEN" => Some("tok".to_owned()),
        "AUDIUS_TRENDING_ENABLED" => Some("maybe".to_owned()),
        _ => None,
    })
    .expect_err("should reject bad boolean");
    assert!(matches!(
        bad_bool,
        ConfigError::InvalidValue {
            var: "AUDIUS_TRENDING_ENABLED",
            ..
        }
    ));

    for bad in ["320", "32k", "999k", "abck"] {
        let err = Config::from_lookup(|k| match k {
            "ADMIN_TOKEN" => Some("tok".to_owned()),
            "HLS_BITRATE" => Some(bad.to_owned()),
            _ => None,
        })
        .expect_err("should reject bad bitrate");
        assert!(matches!(err, ConfigError::InvalidValue { var: "HLS_BITRATE", .. }));
    }
}

#[tokio::test]
async fn local_indexer_and_direct_resolution_stay_inside_music_dir() {
    let dir = TempDirGuard::new("local");
    let music_dir = dir.path.join("music");
    let outside_dir = dir.path.join("outside");
    fs::create_dir_all(&music_dir).unwrap();
    fs::create_dir_all(&outside_dir).unwrap();

    let track_path = music_dir.join("Artist One - Night Track.wav");
    let outside_path = outside_dir.join("Secret - Track.wav");
    write_tiny_wav(&track_path);
    write_tiny_wav(&outside_path);

    let indexed = scan_local_library(&music_dir);
    assert_eq!(indexed.len(), 1);
    assert_eq!(indexed[0].source_kind, "local");
    assert_eq!(indexed[0].artist, "Artist One");
    assert_eq!(indexed[0].title, "Night Track");
    assert!(indexed[0].track_key.starts_with("local:"));

    let source = LocalLibrarySource::new(music_dir);
    let direct_cand = CandidateTrack {
        track_key: indexed[0].track_key.clone(),
        title: "Night Track".to_owned(),
        artist: "Artist One".to_owned(),
        spotify_url: None,
        cover_url: None,
        isrc: None,
        source_kind: Some("local".to_owned()),
        source_ref: Some(indexed[0].source_ref.clone()),
        mood_label: "Late".to_owned(),
        is_discovery: false,
    };
    let resolved = source.find(&direct_cand).await.unwrap().expect("direct hit");
    assert_eq!(resolved.source_kind, "local");
    assert_eq!(resolved.path, fs::canonicalize(&track_path).unwrap());

    // Traversal outside LOCAL_MUSIC_DIR must never resolve directly.
    let escape_cand = CandidateTrack {
        title: "Nonexistent".to_owned(),
        artist: "Ghost".to_owned(),
        source_ref: Some(outside_path.to_string_lossy().into_owned()),
        ..direct_cand
    };
    assert!(source.find(&escape_cand).await.unwrap().is_none());
}

#[tokio::test]
async fn audius_trending_filters_invalid_and_long_tracks_and_resolves_directly() {
    let dir = TempDirGuard::new("audius_trending");
    let cache_dir = dir.path.join("cache");

    let app = Router::new()
        .route(
            "/v1/tracks/trending",
            get(|Query(params): Query<HashMap<String, String>>| async move {
                assert_eq!(params.get("genre").map(String::as_str), Some("Electronic"));
                assert_eq!(params.get("time").map(String::as_str), Some("month"));
                Json(json!({
                    "data": [
                        {
                            "id": "aud_low_effort",
                            "title": "hip hop beat take 2",
                            "user": { "name": "Acoustic Chemist", "is_verified": false },
                            "duration": 140,
                            "play_count": 12,
                            "favorite_count": 0,
                            "repost_count": 0,
                            "is_streamable": true
                        },
                        {
                            "id": "aud_unlisted",
                            "title": "Secret Draft",
                            "user": { "name": "Artist" },
                            "duration": 180,
                            "play_count": 5000,
                            "is_unlisted": true,
                            "is_streamable": true
                        },
                        {
                            "id": "aud_good_1",
                            "title": "Pulse",
                            "user": { "name": "SynthMaker", "is_verified": false },
                            "duration": 210,
                            "play_count": 3089,
                            "favorite_count": 55,
                            "repost_count": 40,
                            "is_available": true,
                            "is_unlisted": false,
                            "is_delete": false,
                            "is_streamable": true,
                            "artwork": { "480x480": "https://img.example/pulse.jpg" }
                        },
                        {
                            "id": "aud_mix_too_long",
                            "title": "1 Hour Set",
                            "user": { "name": "DJ Long" },
                            "duration": 3600,
                            "play_count": 9000,
                            "is_streamable": true
                        },
                        {
                            "id": "aud_unstreamable",
                            "title": "Locked",
                            "user": { "name": "Artist" },
                            "duration": 180,
                            "is_streamable": false
                        }
                    ]
                }))
            }),
        )
        .route(
            "/v1/tracks/{id}/stream",
            get(|AxumPath(id): AxumPath<String>| async move {
                if id == "aud_good_1" {
                    (StatusCode::OK, b"fake-mp3-320k-bytes".to_vec())
                } else {
                    (StatusCode::NOT_FOUND, Vec::new())
                }
            }),
        );

    let base_url = spawn_mock(app).await;
    let source = AudiusSource::with_client_and_base_url(
        reqwest::Client::new(),
        base_url,
        cache_dir.clone(),
        1024 * 1024,
    );

    let seeded = source.fetch_trending_tracks(Some("Electronic"), 10).await;
    assert_eq!(seeded.len(), 1);
    assert_eq!(seeded[0].track_key, "audius:aud_good_1");
    assert_eq!(seeded[0].source_ref, "aud_good_1");
    assert_eq!(seeded[0].duration_ms, Some(210_000));

    let cand = CandidateTrack {
        track_key: seeded[0].track_key.clone(),
        title: seeded[0].title.clone(),
        artist: seeded[0].artist.clone(),
        spotify_url: None,
        cover_url: seeded[0].cover_url.clone(),
        isrc: None,
        source_kind: Some("audius".to_owned()),
        source_ref: Some("aud_good_1".to_owned()),
        mood_label: "Night".to_owned(),
        is_discovery: false,
    };
    let resolved = source.find(&cand).await.unwrap().expect("direct audius hit");
    assert_eq!(resolved.source_kind, "audius");
    assert_eq!(fs::read(&resolved.path).unwrap(), b"fake-mp3-320k-bytes");
}

#[tokio::test]
async fn jamendo_prefers_flac_and_falls_back_to_mp32_and_seeds_popular() {
    let dir = TempDirGuard::new("jamendo");
    let cache_dir = dir.path.join("cache");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let base_url = format!("http://{addr}");
    let base_for_handler = base_url.clone();

    let app = Router::new()
        .route(
            "/v3.0/tracks/",
            get(move |Query(params): Query<HashMap<String, String>>| {
                let base = base_for_handler.clone();
                async move {
                    if let Some(id) = params.get("id") {
                        if id == "jam_1" {
                            return Json(json!({
                                "results": [{
                                    "id": "jam_1",
                                    "name": "Crystal Drift",
                                    "artist_name": "FLAC Artist",
                                    "duration": 180,
                                    "audiodownload_allowed": true,
                                    "audiodownload": format!("{base}/dl/jam_1.flac"),
                                    "audio": format!("{base}/stream/jam_1.mp3")
                                }]
                            }));
                        }
                        if id == "jam_2" {
                            let fmt = params.get("audioformat").map(String::as_str).unwrap_or("");
                            if fmt == "mp32" {
                                return Json(json!({
                                    "results": [{
                                        "id": "jam_2",
                                        "name": "MP3 Fallback",
                                        "artist_name": "Fallback Artist",
                                        "duration": 200,
                                        "audiodownload_allowed": true,
                                        "audio": format!("{base}/stream/jam_2.mp3")
                                    }]
                                }));
                            }
                            return Json(json!({
                                "results": [{
                                    "id": "jam_2",
                                    "name": "MP3 Fallback",
                                    "artist_name": "Fallback Artist",
                                    "duration": 200,
                                    "audiodownload_allowed": false
                                }]
                            }));
                        }
                    }

                    Json(json!({
                        "results": [
                            {
                                "id": "jam_1",
                                "name": "Crystal Drift",
                                "artist_name": "FLAC Artist",
                                "duration": 180,
                                "audiodownload_allowed": true
                            },
                            {
                                "id": "jam_blocked",
                                "name": "No DL",
                                "artist_name": "Artist",
                                "duration": 180,
                                "audiodownload_allowed": false
                            }
                        ]
                    }))
                }
            }),
        )
        .route(
            "/dl/jam_1.flac",
            get(|| async {
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "audio/flac")],
                    b"fLaC-fake-bytes".to_vec(),
                )
                    .into_response()
            }),
        )
        .route(
            "/stream/jam_2.mp3",
            get(|| async {
                (
                    StatusCode::OK,
                    [(header::CONTENT_TYPE, "audio/mpeg")],
                    b"mp3-vbr-fake-bytes".to_vec(),
                )
                    .into_response()
            }),
        );

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let source = JamendoSource::with_client_and_base_url(
        reqwest::Client::new(),
        base_url,
        "client-123",
        cache_dir,
        1024 * 1024,
    );

    let seeded = source.fetch_popular_tracks(Some("hiphop"), 10).await;
    assert_eq!(seeded.len(), 1);
    assert_eq!(seeded[0].track_key, "jamendo:jam_1");

    let flac_cand = CandidateTrack {
        track_key: "jamendo:jam_1".to_owned(),
        title: "Crystal Drift".to_owned(),
        artist: "FLAC Artist".to_owned(),
        spotify_url: None,
        cover_url: None,
        isrc: None,
        source_kind: Some("jamendo".to_owned()),
        source_ref: Some("jam_1".to_owned()),
        mood_label: "Chill".to_owned(),
        is_discovery: false,
    };
    let resolved_flac = source.find(&flac_cand).await.unwrap().expect("flac hit");
    assert_eq!(resolved_flac.path.extension().and_then(|s| s.to_str()), Some("flac"));

    let mp3_cand = CandidateTrack {
        track_key: "jamendo:jam_2".to_owned(),
        title: "MP3 Fallback".to_owned(),
        artist: "Fallback Artist".to_owned(),
        source_ref: Some("jam_2".to_owned()),
        ..flac_cand
    };
    let resolved_mp3 = source.find(&mp3_cand).await.unwrap().expect("mp3 fallback hit");
    assert_eq!(resolved_mp3.path.extension().and_then(|s| s.to_str()), Some("mp3"));
}

#[tokio::test]
async fn catalog_sync_and_selector_prioritize_playable_sources_over_unmatched_spotify_rows() {
    let dir = TempDirGuard::new("sync_selector");
    let music_dir = dir.path.join("music");
    let cache_dir = dir.path.join("cache");
    fs::create_dir_all(&music_dir).unwrap();
    write_tiny_wav(&music_dir.join("Local DJ - Ready.wav"));

    let pool = db::init_pool("sqlite::memory:").await.unwrap();
    // Seed an unmatched Spotify track with high listening score.
    sqlx::query("INSERT INTO tracks (track_key, title, artist, spotify_url) VALUES ('spotify:track:abc', 'Unmatched', 'Big Star', 'https://open.spotify.com/track/abc')")
        .execute(&pool)
        .await
        .unwrap();
    for i in 0..5 {
        sqlx::query("INSERT INTO listens (played_at, track_key, ms_played, skipped) VALUES (?, 'spotify:track:abc', 180000, 0)")
            .bind(format!("2026-12-30T14:0{i}:00Z"))
            .execute(&pool)
            .await
            .unwrap();
    }

    let app = Router::new().route(
        "/v1/tracks/trending",
        get(|| async {
            Json(json!({
                "data": [{
                    "id": "aud_seed_1",
                    "title": "Underground Wave",
                    "user": { "name": "Indie Beat" },
                    "duration": 195,
                    "is_streamable": true
                }]
            }))
        }),
    );
    let audius_url = spawn_mock(app).await;
    let audius = AudiusSource::with_client_and_base_url(
        reqwest::Client::new(),
        audius_url,
        cache_dir.clone(),
        1024 * 1024,
    );

    let mut config = Config {
        bind_addr: "127.0.0.1:0".to_owned(),
        database_url: "sqlite::memory:".to_owned(),
        admin_token: "tok".to_owned(),
        local_music_dir: music_dir.to_string_lossy().into_owned(),
        hls_dir: dir.path.join("hls").to_string_lossy().into_owned(),
        hls_bitrate: "320k".to_owned(),
        cache_dir: cache_dir.to_string_lossy().into_owned(),
        cache_max_mb: 16,
        spotify_client_id: None,
        spotify_client_secret: None,
        spotify_redirect_uri: None,
        lastfm_api_key: None,
        acoustid_api_key: None,
        jamendo_client_id: None,
        audius_trending_enabled: false,
        audius_genres: vec!["Hip-Hop/Rap".to_owned()],
    };

    let disabled_stats = sync_catalog_once(&pool, &config, &audius, None).await;
    assert_eq!(disabled_stats.local_indexed, 1);
    assert_eq!(disabled_stats.audius_seeded, 0);

    config.audius_trending_enabled = true;
    let stats = sync_catalog_once(&pool, &config, &audius, None).await;
    assert_eq!(stats.local_indexed, 1);
    assert_eq!(stats.audius_seeded, 1);

    let picked = selector::select_next_track(&pool, 14, None).await.unwrap();
    assert!(
        picked.source_kind.is_some() && picked.source_ref.is_some(),
        "selector must prefer resolved playable tracks over unmatched Spotify metadata rows, got {picked:?}"
    );
    assert_ne!(picked.track_key, "spotify:track:abc");
}
