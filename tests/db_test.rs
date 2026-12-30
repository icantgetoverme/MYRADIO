use std::collections::HashMap;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use spotify_radio::config::{Config, ConfigError};
use spotify_radio::db;

#[tokio::test]
async fn init_pool_creates_expected_tables() {
    let pool = db::init_pool("sqlite::memory:")
        .await
        .expect("in-memory database pool should initialize");

    let rows: Vec<(String,)> = sqlx::query_as(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '_sqlx_%' ORDER BY name",
    )
    .fetch_all(&pool)
    .await
    .expect("should query sqlite_master");

    let table_names: Vec<&str> = rows.iter().map(|(name,)| name.as_str()).collect();
    assert_eq!(
        table_names,
        vec![
            "audio_analysis",
            "listens",
            "oauth_tokens",
            "play_history",
            "tracks",
        ]
    );
}

#[tokio::test]
async fn listens_enforces_unique_played_at_and_track_key() {
    let pool = db::init_pool("sqlite::memory:")
        .await
        .expect("in-memory database pool should initialize");

    sqlx::query(
        "INSERT INTO listens (played_at, track_key, ms_played, reason_end, skipped) VALUES (?, ?, ?, ?, ?)",
    )
    .bind("2026-12-30T12:00:00Z")
    .bind("spotify:track:abc")
    .bind(180_000_i64)
    .bind("trackdone")
    .bind(0_i64)
    .execute(&pool)
    .await
    .expect("first listen insert should succeed");

    let duplicate = sqlx::query(
        "INSERT INTO listens (played_at, track_key, ms_played, reason_end, skipped) VALUES (?, ?, ?, ?, ?)",
    )
    .bind("2026-12-30T12:00:00Z")
    .bind("spotify:track:abc")
    .bind(180_000_i64)
    .bind("trackdone")
    .bind(0_i64)
    .execute(&pool)
    .await;
    assert!(duplicate.is_err(), "duplicate (played_at, track_key) must fail");

    sqlx::query(
        "INSERT OR IGNORE INTO listens (played_at, track_key, ms_played, reason_end, skipped) VALUES (?, ?, ?, ?, ?)",
    )
    .bind("2026-12-30T12:00:00Z")
    .bind("spotify:track:abc")
    .bind(180_000_i64)
    .bind("trackdone")
    .bind(0_i64)
    .execute(&pool)
    .await
    .expect("INSERT OR IGNORE should succeed");

    let (count,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM listens")
        .fetch_one(&pool)
        .await
        .expect("should count listens");
    assert_eq!(count, 1);
}

#[tokio::test]
async fn schema_supports_tracks_audio_analysis_play_history_and_oauth_tokens() {
    let pool = db::init_pool("sqlite::memory:")
        .await
        .expect("in-memory database pool should initialize");

    sqlx::query(
        "INSERT INTO tracks (track_key, title, artist, album, duration_ms, isrc, spotify_uri, spotify_url, cover_url, source_kind, source_ref) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind("artist::title")
    .bind("Track Title")
    .bind("Artist Name")
    .bind("Album Name")
    .bind(210_000_i64)
    .bind("USABC1234567")
    .bind("spotify:track:xyz")
    .bind("https://open.spotify.com/track/xyz")
    .bind("https://i.scdn.co/image/cover")
    .bind("local")
    .bind("/music/track.mp3")
    .execute(&pool)
    .await
    .expect("tracks insert should succeed");

    sqlx::query(
        "INSERT INTO audio_analysis (track_key, bpm, key_camelot, downbeat_offset_secs, duration_secs, best_exit_bar_start, best_exit_bar_end, intro_lufs, global_lufs) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind("artist::title")
    .bind(122.5_f64)
    .bind("8A")
    .bind(0.42_f64)
    .bind(210.0_f64)
    .bind(192.0_f64)
    .bind(208.0_f64)
    .bind(-16.2_f64)
    .bind(-13.8_f64)
    .execute(&pool)
    .await
    .expect("audio_analysis insert should succeed");

    sqlx::query(
        "INSERT INTO play_history (track_key, played_at, mood, source_kind) VALUES (?, ?, ?, ?)",
    )
    .bind("artist::title")
    .bind("2026-12-30T12:05:00Z")
    .bind("late-night")
    .bind("local")
    .execute(&pool)
    .await
    .expect("play_history insert should succeed");

    sqlx::query(
        "INSERT INTO oauth_tokens (provider, access_token, refresh_token, expires_at) VALUES (?, ?, ?, ?)",
    )
    .bind("spotify")
    .bind("access-tok")
    .bind("refresh-tok")
    .bind("2026-12-30T13:05:00Z")
    .execute(&pool)
    .await
    .expect("oauth_tokens insert should succeed");

    let (updated_at,): (String,) =
        sqlx::query_as("SELECT updated_at FROM tracks WHERE track_key = 'artist::title'")
            .fetch_one(&pool)
            .await
            .expect("should read track updated_at");
    assert!(!updated_at.is_empty());

    let (analyzed_at,): (String,) =
        sqlx::query_as("SELECT analyzed_at FROM audio_analysis WHERE track_key = 'artist::title'")
            .fetch_one(&pool)
            .await
            .expect("should read audio_analysis analyzed_at");
    assert!(!analyzed_at.is_empty());
}

#[tokio::test]
async fn init_pool_enables_wal_and_foreign_keys_for_file_db() {
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos();
    let dir: PathBuf = std::env::temp_dir().join(format!("spotify-radio-db-test-{unique}"));
    let db_path = dir.join("radio.db");
    let url = format!("sqlite://{}?mode=rwc", db_path.display());

    let pool = db::init_pool(&url)
        .await
        .expect("file-backed pool should initialize");

    let (journal_mode,): (String,) = sqlx::query_as("PRAGMA journal_mode")
        .fetch_one(&pool)
        .await
        .expect("should read journal_mode");
    assert_eq!(journal_mode.to_lowercase(), "wal");

    let (foreign_keys,): (i64,) = sqlx::query_as("PRAGMA foreign_keys")
        .fetch_one(&pool)
        .await
        .expect("should read foreign_keys");
    assert_eq!(foreign_keys, 1);

    pool.close().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn config_from_lookup_applies_defaults_and_requires_admin_token() {
    let empty: HashMap<&str, &str> = HashMap::new();
    let err = Config::from_lookup(|k| empty.get(k).map(|v| (*v).to_string()))
        .expect_err("missing ADMIN_TOKEN must fail");
    assert!(matches!(err, ConfigError::MissingVar("ADMIN_TOKEN")));

    let blank = HashMap::from([("ADMIN_TOKEN", "   ")]);
    let err = Config::from_lookup(|k| blank.get(k).map(|v| (*v).to_string()))
        .expect_err("blank ADMIN_TOKEN must fail");
    assert!(matches!(err, ConfigError::EmptyVar("ADMIN_TOKEN")));

    let minimal = HashMap::from([("ADMIN_TOKEN", "secret-token"), ("LASTFM_API_KEY", "  ")]);
    let cfg = Config::from_lookup(|k| minimal.get(k).map(|v| (*v).to_string()))
        .expect("minimal config should succeed");
    assert_eq!(cfg.bind_addr, "0.0.0.0:8080");
    assert_eq!(cfg.database_url, "sqlite://data/radio.db?mode=rwc");
    assert_eq!(cfg.admin_token, "secret-token");
    assert_eq!(cfg.local_music_dir, "./music");
    assert_eq!(cfg.hls_dir, "./hls");
    assert_eq!(cfg.cache_dir, "./cache");
    assert_eq!(cfg.cache_max_mb, 512);
    assert_eq!(cfg.spotify_client_id, None);
    assert_eq!(cfg.spotify_client_secret, None);
    assert_eq!(cfg.spotify_redirect_uri, None);
    assert_eq!(cfg.lastfm_api_key, None);
    assert_eq!(cfg.acoustid_api_key, None);
}

#[test]
fn config_from_lookup_parses_overrides_and_rejects_bad_cache_max_mb() {
    let valid = HashMap::from([
        ("BIND_ADDR", "127.0.0.1:9000"),
        ("DATABASE_URL", "sqlite::memory:"),
        ("ADMIN_TOKEN", "tok"),
        ("LOCAL_MUSIC_DIR", "/srv/music"),
        ("HLS_DIR", "/srv/hls"),
        ("CACHE_DIR", "/srv/cache"),
        ("CACHE_MAX_MB", "256"),
        ("SPOTIFY_CLIENT_ID", "cid"),
        ("SPOTIFY_CLIENT_SECRET", "csec"),
        ("SPOTIFY_REDIRECT_URI", "https://radio.example/callback"),
        ("LASTFM_API_KEY", "lfm"),
        ("ACOUSTID_API_KEY", "aid"),
    ]);
    let cfg = Config::from_lookup(|k| valid.get(k).map(|v| (*v).to_string()))
        .expect("override config should succeed");
    assert_eq!(cfg.bind_addr, "127.0.0.1:9000");
    assert_eq!(cfg.database_url, "sqlite::memory:");
    assert_eq!(cfg.local_music_dir, "/srv/music");
    assert_eq!(cfg.hls_dir, "/srv/hls");
    assert_eq!(cfg.cache_dir, "/srv/cache");
    assert_eq!(cfg.cache_max_mb, 256);
    assert_eq!(cfg.spotify_client_id.as_deref(), Some("cid"));
    assert_eq!(cfg.spotify_client_secret.as_deref(), Some("csec"));
    assert_eq!(
        cfg.spotify_redirect_uri.as_deref(),
        Some("https://radio.example/callback")
    );
    assert_eq!(cfg.lastfm_api_key.as_deref(), Some("lfm"));
    assert_eq!(cfg.acoustid_api_key.as_deref(), Some("aid"));

    let invalid = HashMap::from([("ADMIN_TOKEN", "tok"), ("CACHE_MAX_MB", "not-a-number")]);
    let err = Config::from_lookup(|k| invalid.get(k).map(|v| (*v).to_string()))
        .expect_err("invalid CACHE_MAX_MB must fail");
    assert!(matches!(err, ConfigError::InvalidValue { var: "CACHE_MAX_MB", .. }));
}
