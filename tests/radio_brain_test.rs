use std::sync::{Arc, Mutex};

use chrono::{DateTime, Duration, SecondsFormat, Utc};
use spotify_radio::db;
use spotify_radio::radio_brain::discovery::{
    fetch_similar_tracks_with_client, parse_lastfm_similar_artists, parse_lastfm_similar_tracks,
    parse_listenbrainz_similar,
};
use spotify_radio::radio_brain::mood::build_hourly_profile_at;
use spotify_radio::radio_brain::selector::{
    camelot_compatible, select_next_track, select_next_track_with_discovery,
};
use spotify_radio::radio_brain::{AnalyzedTrack, BrainError, DiscoveryCandidate};
use sqlx::SqlitePool;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

async fn seed_track(
    pool: &SqlitePool,
    track_key: &str,
    title: &str,
    artist: &str,
    spotify_url: Option<&str>,
    cover_url: Option<&str>,
    isrc: Option<&str>,
) {
    sqlx::query(
        "INSERT INTO tracks (track_key, title, artist, spotify_url, cover_url, isrc) \
         VALUES (?, ?, ?, ?, ?, ?)",
    )
    .bind(track_key)
    .bind(title)
    .bind(artist)
    .bind(spotify_url)
    .bind(cover_url)
    .bind(isrc)
    .execute(pool)
    .await
    .expect("seed track");
}

async fn seed_analysis(pool: &SqlitePool, track_key: &str, bpm: Option<f64>, key: Option<&str>) {
    sqlx::query(
        "INSERT INTO audio_analysis (track_key, bpm, key_camelot, duration_secs) \
         VALUES (?, ?, ?, 200.0)",
    )
    .bind(track_key)
    .bind(bpm)
    .bind(key)
    .execute(pool)
    .await
    .expect("seed analysis");
}

async fn seed_listen(pool: &SqlitePool, played_at: &str, track_key: &str, skipped: i64) {
    sqlx::query(
        "INSERT INTO listens (played_at, track_key, ms_played, reason_end, skipped) \
         VALUES (?, ?, 180000, ?, ?)",
    )
    .bind(played_at)
    .bind(track_key)
    .bind(if skipped == 0 { "trackdone" } else { "fwdbtn" })
    .bind(skipped)
    .execute(pool)
    .await
    .expect("seed listen");
}

async fn seed_play_history(pool: &SqlitePool, track_key: &str, played_at: &str) {
    sqlx::query("INSERT INTO play_history (track_key, played_at, mood) VALUES (?, ?, 'test')")
        .bind(track_key)
        .bind(played_at)
        .execute(pool)
        .await
        .expect("seed play_history");
}

#[derive(Debug, Clone)]
struct RecordedRequest {
    path: String,
}

#[derive(Debug, Clone)]
struct MockResponse {
    status: u16,
    reason: &'static str,
    body: String,
}

async fn spawn_mock_server<F>(handler: F) -> (String, Arc<Mutex<Vec<RecordedRequest>>>)
where
    F: Fn(&RecordedRequest) -> MockResponse + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock server");
    let addr = listener.local_addr().expect("mock addr");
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
                let header_text = String::from_utf8_lossy(&buf[..header_end]);
                let request_line = header_text.lines().next().unwrap_or_default();
                let path = request_line
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or_default()
                    .to_owned();
                let req = RecordedRequest { path };
                recorded.lock().expect("lock").push(req.clone());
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
async fn build_hourly_profile_ranks_morning_artists_filters_365d_and_penalizes_skips() {
    let pool = db::init_pool("sqlite::memory:").await.expect("init db");
    let now: DateTime<Utc> = "2026-12-30T12:00:00Z".parse().expect("parse now");

    seed_track(&pool, "m1", "Dawn", "Morning Chill", None, None, None).await;
    seed_track(
        &pool,
        "m_adj",
        "Later Dawn",
        "Nine AM Artist",
        None,
        None,
        None,
    )
    .await;
    seed_track(
        &pool,
        "m_skip",
        "Skipped Morning",
        "Skip Heavy",
        None,
        None,
        None,
    )
    .await;
    seed_track(
        &pool,
        "m_old",
        "Ancient Morning",
        "Stale Artist",
        None,
        None,
        None,
    )
    .await;
    seed_track(
        &pool,
        "m_future",
        "Tomorrow Morning",
        "Future Artist",
        None,
        None,
        None,
    )
    .await;
    seed_track(&pool, "n1", "Midnight Rave", "Night Rave", None, None, None).await;

    seed_analysis(&pool, "m1", Some(85.0), Some("8A")).await;
    seed_analysis(&pool, "m_adj", Some(90.0), Some("9A")).await;
    seed_analysis(&pool, "m_skip", Some(110.0), Some("2B")).await;
    seed_analysis(&pool, "n1", Some(135.0), Some("4A")).await;

    // 3 non-skipped morning plays at 08:xx
    seed_listen(&pool, "2026-12-20T08:05:00Z", "m1", 0).await;
    seed_listen(&pool, "2026-12-21T08:25:00Z", "m1", 0).await;
    seed_listen(&pool, "2026-12-22T08:55:00Z", "m1", 0).await;
    // Offset timestamp equal to 08:15Z
    seed_listen(&pool, "2026-12-23T10:15:00+02:00", "m1", 0).await;

    // 1 adjacent-hour play at 09:10Z (should count less than exact hour)
    seed_listen(&pool, "2026-12-20T09:10:00Z", "m_adj", 0).await;

    // 1 play + 4 skips at 08:xx -> negative score (1.0 - 2.0 = -1.0)
    seed_listen(&pool, "2026-12-20T08:30:00Z", "m_skip", 0).await;
    seed_listen(&pool, "2026-12-21T08:30:00Z", "m_skip", 1).await;
    seed_listen(&pool, "2026-12-22T08:30:00Z", "m_skip", 1).await;
    seed_listen(&pool, "2026-12-23T08:30:00Z", "m_skip", 1).await;
    seed_listen(&pool, "2026-12-24T08:30:00Z", "m_skip", 1).await;

    // Older than rolling 365 days (excluded)
    seed_listen(&pool, "2025-12-20T08:00:00Z", "m_old", 0).await;
    // Future listen relative to `now` (excluded)
    seed_listen(&pool, "2026-12-31T08:00:00Z", "m_future", 0).await;

    // Night energetic plays at 23:xx
    seed_listen(&pool, "2026-12-20T23:05:00Z", "n1", 0).await;
    seed_listen(&pool, "2026-12-21T23:45:00Z", "n1", 0).await;

    let morning = build_hourly_profile_at(&pool, 8, now)
        .await
        .expect("morning profile");
    assert_eq!(morning.hour, 8);
    assert_eq!(morning.label, "chill morning");
    assert_eq!(morning.top_artists[0].0, "Morning Chill");
    assert!((morning.top_artists[0].1 - 4.0).abs() < 1e-6);
    assert_eq!(morning.top_artists[1].0, "Nine AM Artist");
    assert!((morning.top_artists[1].1 - 0.25).abs() < 1e-6);
    assert!(morning.top_artists.iter().all(|(a, _)| a != "Night Rave"));
    assert!(morning.top_artists.iter().all(|(a, _)| a != "Stale Artist"));
    assert!(morning
        .top_artists
        .iter()
        .all(|(a, _)| a != "Future Artist"));
    let skip_entry = morning
        .top_artists
        .iter()
        .find(|(a, _)| a == "Skip Heavy")
        .expect("skip heavy present with negative score");
    assert!(skip_entry.1 < 0.0);
    let bpm = morning.avg_bpm.expect("morning avg_bpm");
    assert!((bpm - 90.0).abs() < 1e-6, "expected 90.0 BPM, got {bpm}");

    let night = build_hourly_profile_at(&pool, 23, now)
        .await
        .expect("night profile");
    assert_eq!(night.hour, 23);
    assert_eq!(night.label, "energetic night");
    assert_eq!(night.top_artists[0].0, "Night Rave");
    assert_eq!(night.top_tracks[0].0, "n1");
    assert!((night.avg_bpm.expect("night avg_bpm") - 135.0).abs() < 1e-6);

    let err = build_hourly_profile_at(&pool, 24, now)
        .await
        .expect_err("hour 24 must fail");
    assert!(matches!(err, BrainError::InvalidHour(24)));
}

#[tokio::test]
async fn build_hourly_profile_wraps_around_midnight() {
    let pool = db::init_pool("sqlite::memory:").await.expect("init db");
    let now: DateTime<Utc> = "2026-12-30T12:00:00Z".parse().expect("parse now");

    seed_track(&pool, "t0", "Zero Hour", "Midnight Artist", None, None, None).await;
    seed_track(&pool, "t23", "Late Hour", "Late Artist", None, None, None).await;

    seed_listen(&pool, "2026-12-29T00:15:00Z", "t0", 0).await;
    seed_listen(&pool, "2026-12-29T23:30:00Z", "t23", 0).await;

    let profile = build_hourly_profile_at(&pool, 0, now)
        .await
        .expect("hour 0 profile");
    assert_eq!(profile.label, "night");
    assert_eq!(profile.top_artists[0], ("Midnight Artist".to_owned(), 1.0));
    assert_eq!(profile.top_artists[1], ("Late Artist".to_owned(), 0.25));
}

#[test]
fn camelot_compatible_handles_exact_relative_wraparound_and_invalid() {
    assert!(camelot_compatible("8A", "8A"));
    assert!(camelot_compatible("8a", " 8A "));
    assert!(camelot_compatible("8A", "8B"));
    assert!(camelot_compatible("12B", "12A"));
    assert!(camelot_compatible("12A", "1A"));
    assert!(camelot_compatible("1B", "12B"));
    assert!(camelot_compatible("7A", "8A"));
    assert!(camelot_compatible("8A", "7A"));

    assert!(!camelot_compatible("8A", "9B"));
    assert!(!camelot_compatible("8A", "10A"));
    assert!(!camelot_compatible("1A", "3A"));
    assert!(!camelot_compatible("0A", "1A"));
    assert!(!camelot_compatible("13A", "12A"));
    assert!(!camelot_compatible("8C", "8A"));
    assert!(!camelot_compatible("Am", "8A"));
    assert!(!camelot_compatible("", "8A"));
}

fn recent_utc_at_hour(days_ago: i64, hour: u32, minute: u32) -> String {
    let target_date = (Utc::now() - Duration::days(days_ago)).date_naive();
    target_date
        .and_hms_opt(hour, minute, 0)
        .expect("valid hour/minute")
        .and_utc()
        .to_rfc3339_opts(SecondsFormat::Secs, true)
}

#[tokio::test]
async fn build_hourly_profile_excludes_over_365d_and_keeps_offsets_within_window() {
    let pool = db::init_pool("sqlite::memory:").await.expect("init db");
    let now: DateTime<Utc> = "2026-12-30T12:00:00Z".parse().expect("parse now");

    seed_track(&pool, "t_exact", "Exact Cutoff", "Exact", None, None, None).await;
    seed_track(&pool, "t_offset", "Offset Inside", "Offset", None, None, None).await;
    seed_track(&pool, "t_just_old", "Just Expired", "JustOld", None, None, None).await;
    seed_track(&pool, "t_very_old", "Very Old", "VeryOld", None, None, None).await;

    // Exactly 365 days before now -> included.
    seed_listen(&pool, "2025-12-30T12:00:00Z", "t_exact", 0).await;
    // 364d 12h before now written with -12:00 offset -> UTC is 2025-12-31T00:00:00Z,
    // wall-clock string starts with 2025-12-30T12:00:00-12:00 (passes SQL 1-day margin!).
    seed_listen(&pool, "2025-12-30T12:00:00-12:00", "t_offset", 0).await;
    // 365 days + 1 second before now -> passes SQL 1-day margin, excluded by exact Rust cutoff.
    seed_listen(&pool, "2025-12-30T11:59:59Z", "t_just_old", 0).await;
    // 400 days before now -> excluded by SQL pre-filter.
    seed_listen(&pool, "2025-11-25T12:00:00Z", "t_very_old", 0).await;

    let profile = build_hourly_profile_at(&pool, 12, now)
        .await
        .expect("noon profile");
    assert!(profile.top_artists.iter().any(|(a, _)| a == "Exact"));
    assert!(profile.top_artists.iter().all(|(a, _)| a != "JustOld"));
    assert!(profile.top_artists.iter().all(|(a, _)| a != "VeryOld"));

    let midnight_profile = build_hourly_profile_at(&pool, 0, now)
        .await
        .expect("midnight profile");
    assert_eq!(midnight_profile.top_artists, vec![("Offset".to_owned(), 1.0)]);
}

#[tokio::test]
async fn selector_prefers_camelot_compatible_and_avoids_last_25_played() {
    let pool = db::init_pool("sqlite::memory:").await.expect("init db");
    let base: DateTime<Utc> = (Utc::now() - Duration::days(2))
        .date_naive()
        .and_hms_opt(8, 0, 0)
        .expect("valid hour")
        .and_utc();

    // Seed 25 recently played tracks (including a super-loved exact-key track that must be skipped).
    for i in 0..25 {
        let key = format!("recent_{i:02}");
        seed_track(&pool, &key, &format!("Recent {i}"), "Morning", None, None, None).await;
        seed_analysis(&pool, &key, Some(90.0), Some("8A")).await;
        let ts = (base + Duration::minutes(i)).to_rfc3339_opts(SecondsFormat::Secs, true);
        seed_play_history(&pool, &key, &ts).await;
    }
    // Give recent_24 huge listen count at 08:00 to confirm recency exclusion beats mood score.
    for d in 0..10 {
        let ts = (base - Duration::days(d)).to_rfc3339_opts(SecondsFormat::Secs, true);
        seed_listen(&pool, &ts, "recent_24", 0).await;
    }

    // Two unplayed morning tracks: incompatible (3B) with 2 plays vs compatible (9A) with 1 play.
    seed_track(&pool, "unplayed_incompat", "Clash", "Other", None, None, None).await;
    seed_analysis(&pool, "unplayed_incompat", Some(90.0), Some("3B")).await;
    seed_listen(&pool, &recent_utc_at_hour(3, 8, 10), "unplayed_incompat", 0).await;
    seed_listen(&pool, &recent_utc_at_hour(4, 8, 10), "unplayed_incompat", 0).await;

    seed_track(&pool, "unplayed_compat", "Flow", "Morning", None, None, None).await;
    seed_analysis(&pool, "unplayed_compat", Some(88.0), Some("9A")).await;
    seed_listen(&pool, &recent_utc_at_hour(3, 8, 20), "unplayed_compat", 0).await;

    let last = AnalyzedTrack {
        track_key: "seed_last".to_owned(),
        bpm: Some(90.0),
        key_camelot: Some("8A".to_owned()),
    };
    let chosen = select_next_track(&pool, 8, Some(&last))
        .await
        .expect("select track");
    assert_eq!(chosen.track_key, "unplayed_compat");
    assert!(!chosen.is_discovery);
    assert!(chosen.mood_label.contains("morning"));
}

#[tokio::test]
async fn selector_falls_back_to_oldest_when_all_tracks_in_recent_25() {
    let pool = db::init_pool("sqlite::memory:").await.expect("init db");
    let base: DateTime<Utc> = (Utc::now() - Duration::days(2))
        .date_naive()
        .and_hms_opt(8, 0, 0)
        .expect("valid hour")
        .and_utc();

    for i in 0..5 {
        let key = format!("only_{i}");
        seed_track(&pool, &key, &format!("Only {i}"), "Artist", None, None, None).await;
        let ts = (base + Duration::minutes(i)).to_rfc3339_opts(SecondsFormat::Secs, true);
        seed_play_history(&pool, &key, &ts).await;
    }

    let chosen = select_next_track(&pool, 8, None)
        .await
        .expect("should fall back to oldest played track");
    assert_eq!(chosen.track_key, "only_0");
}

#[tokio::test]
async fn selector_applies_70_30_split_and_falls_back_when_no_discovery() {
    let pool = db::init_pool("sqlite::memory:").await.expect("init db");
    let err = select_next_track(&pool, 8, None)
        .await
        .expect_err("empty catalog must error");
    assert!(matches!(err, BrainError::NoTracksAvailable));

    seed_track(
        &pool,
        "fav_1",
        "Morning Favorite",
        "Fav Artist",
        Some("https://open.spotify.com/track/fav1"),
        Some("https://cover/fav1"),
        Some("USFAV0000001"),
    )
    .await;
    seed_track(
        &pool,
        "existing_disc",
        "Known Gem",
        "Gem Artist",
        Some("https://open.spotify.com/track/gem1"),
        Some("https://cover/gem1"),
        Some("USGEM0000001"),
    )
    .await;
    seed_listen(&pool, &recent_utc_at_hour(2, 8, 15), "fav_1", 0).await;

    let discoveries = vec![
        DiscoveryCandidate {
            title: "Known Gem".to_owned(),
            artist: "Gem Artist".to_owned(),
            score: 0.95,
            source: "lastfm".to_owned(),
        },
        DiscoveryCandidate {
            title: "Brand New".to_owned(),
            artist: "Fresh Artist".to_owned(),
            score: 0.50,
            source: "listenbrainz".to_owned(),
        },
    ];

    let fav = select_next_track_with_discovery(&pool, 8, None, &discoveries, 0.69)
        .await
        .expect("favorite pick");
    assert_eq!(fav.track_key, "fav_1");
    assert!(!fav.is_discovery);

    let disc = select_next_track_with_discovery(&pool, 8, None, &discoveries, 0.70)
        .await
        .expect("discovery pick");
    assert_eq!(disc.track_key, "existing_disc");
    assert!(disc.is_discovery);
    assert_eq!(
        disc.spotify_url.as_deref(),
        Some("https://open.spotify.com/track/gem1")
    );
    assert_eq!(disc.isrc.as_deref(), Some("USGEM0000001"));

    // When discovery track is recently played, selector picks next unmatched discovery candidate.
    seed_play_history(&pool, "existing_disc", &recent_utc_at_hour(1, 8, 0)).await;
    let new_disc = select_next_track_with_discovery(&pool, 8, None, &discoveries, 0.90)
        .await
        .expect("unmatched discovery pick");
    assert!(new_disc.is_discovery);
    assert_eq!(new_disc.title, "Brand New");
    assert_eq!(new_disc.artist, "Fresh Artist");
    assert!(new_disc.track_key.starts_with("discovery:"));

    // Empty discovery falls back gracefully to favorites even when roll >= 0.70.
    let fallback = select_next_track_with_discovery(&pool, 8, None, &[], 0.95)
        .await
        .expect("fallback favorite");
    assert_eq!(fallback.track_key, "fav_1");
    assert!(!fallback.is_discovery);
}

#[tokio::test]
async fn selector_generates_distinct_keys_for_non_ascii_discovery_candidates() {
    let pool = db::init_pool("sqlite::memory:").await.expect("init db");
    let discoveries = vec![
        DiscoveryCandidate {
            title: "群青日和".to_owned(),
            artist: "東京事変".to_owned(),
            score: 0.95,
            source: "lastfm".to_owned(),
        },
        DiscoveryCandidate {
            title: "Группа крови".to_owned(),
            artist: "Кино".to_owned(),
            score: 0.80,
            source: "listenbrainz".to_owned(),
        },
    ];

    let first = select_next_track_with_discovery(&pool, 8, None, &discoveries, 0.85)
        .await
        .expect("first non-ascii discovery");
    assert_eq!(first.track_key, "discovery:東京事変:群青日和");
    assert!(first.is_discovery);

    seed_play_history(&pool, &first.track_key, &recent_utc_at_hour(1, 8, 0)).await;

    let second = select_next_track_with_discovery(&pool, 8, None, &discoveries, 0.85)
        .await
        .expect("second non-ascii discovery");
    assert_eq!(second.track_key, "discovery:кино:группа-крови");
    assert!(second.is_discovery);
    assert_ne!(first.track_key, second.track_key);
    assert_ne!(first.track_key, "discovery::");
    assert_ne!(second.track_key, "discovery::");
}

#[tokio::test]
async fn selector_avoids_repeating_last_track_back_to_back_when_alternatives_exist() {
    let pool = db::init_pool("sqlite::memory:").await.expect("init db");
    seed_track(&pool, "solo", "Solo", "Artist", None, None, None).await;
    let last = AnalyzedTrack {
        track_key: "solo".to_owned(),
        bpm: Some(100.0),
        key_camelot: Some("8A".to_owned()),
    };
    let single = select_next_track(&pool, 10, Some(&last))
        .await
        .expect("single track fallback");
    assert_eq!(single.track_key, "solo");

    seed_track(&pool, "alt", "Alt", "Artist", None, None, None).await;
    seed_listen(&pool, &recent_utc_at_hour(2, 10, 0), "solo", 0).await;
    seed_listen(&pool, &recent_utc_at_hour(3, 10, 0), "solo", 0).await;
    let next = select_next_track(&pool, 10, Some(&last))
        .await
        .expect("avoid repeating last track");
    assert_eq!(next.track_key, "alt");
}

#[test]
fn discovery_parsers_handle_lastfm_and_listenbrainz_and_malformed_json() {
    let lastfm_tracks = r#"{
        "similartracks": {
            "track": [
                {"name": "Low Match", "match": 0.42, "artist": {"name": "Artist B"}},
                {"name": "High Match", "match": "0.91", "artist": {"name": "Artist A"}},
                {"name": "   ", "match": "0.99", "artist": {"name": "Ghost"}},
                {"name": "Neg", "match": -0.5, "artist": {"name": "Artist C"}}
            ]
        }
    }"#;
    let parsed = parse_lastfm_similar_tracks(lastfm_tracks);
    assert_eq!(parsed.len(), 3);
    assert_eq!(parsed[0].title, "High Match");
    assert_eq!(parsed[0].artist, "Artist A");
    assert!((parsed[0].score - 0.91).abs() < 1e-6);
    assert_eq!(parsed[0].source, "lastfm");
    assert_eq!(parsed[1].title, "Low Match");
    assert_eq!(parsed[2].score, 0.0);

    let lastfm_artists = r#"{
        "similarartists": {
            "artist": [
                {"name": "Massive Attack", "match": "0.88"}
            ]
        }
    }"#;
    let parsed_artists = parse_lastfm_similar_artists(lastfm_artists);
    assert_eq!(parsed_artists.len(), 1);
    assert_eq!(parsed_artists[0].artist, "Massive Attack");
    assert_eq!(parsed_artists[0].source, "lastfm_artist");

    let lb_recordings = r#"[
        {"recording_name": "Rec Two", "artist_credit_name": "LB Artist 2", "score": 500},
        {"recording_name": "Rec One", "artist_credit_name": "LB Artist 1", "score": 900}
    ]"#;
    let parsed_lb = parse_listenbrainz_similar(lb_recordings);
    assert_eq!(parsed_lb.len(), 2);
    assert_eq!(parsed_lb[0].title, "Rec One");
    assert_eq!(parsed_lb[0].artist, "LB Artist 1");
    assert_eq!(parsed_lb[0].source, "listenbrainz");

    assert!(parse_lastfm_similar_tracks("not-json").is_empty());
    assert!(parse_lastfm_similar_artists("{}").is_empty());
    assert!(parse_listenbrainz_similar("not-json").is_empty());
}

#[tokio::test]
async fn fetch_similar_tracks_uses_lastfm_then_listenbrainz_and_degrades_offline() {
    let (mock_url, requests) = spawn_mock_server(|req| {
        if req.path.contains("method=track.getSimilar") && req.path.contains("Hit+Track") {
            return MockResponse {
                status: 200,
                reason: "OK",
                body: r#"{"similartracks":{"track":[{"name":"Twin","match":"0.87","artist":{"name":"Twin Artist"}}]}}"#.to_owned(),
            };
        }
        if req.path.contains("method=track.getSimilar") {
            return MockResponse {
                status: 200,
                reason: "OK",
                body: r#"{"similartracks":{"track":[]}}"#.to_owned(),
            };
        }
        if req.path.contains("method=artist.getSimilar") && req.path.contains("ArtistFallback") {
            return MockResponse {
                status: 200,
                reason: "OK",
                body: r#"{"similarartists":{"artist":[{"name":"Echo Artist","match":"0.75"}]}}"#.to_owned(),
            };
        }
        if req.path.contains("method=artist.getSimilar") {
            return MockResponse {
                status: 200,
                reason: "OK",
                body: r#"{"similarartists":{"artist":[]}}"#.to_owned(),
            };
        }
        if req.path.starts_with("/mbid-mapping/json") {
            return MockResponse {
                status: 200,
                reason: "OK",
                body: r#"[{"recording_mbid":"rec-123","artist_mbids":["art-456"]}]"#.to_owned(),
            };
        }
        if req.path.starts_with("/similar-recordings/json") {
            return MockResponse {
                status: 200,
                reason: "OK",
                body: r#"[{"recording_name":"LB Track","artist_credit_name":"LB Artist","score":777}]"#.to_owned(),
            };
        }
        MockResponse {
            status: 500,
            reason: "Internal Server Error",
            body: r#"{}"#.to_owned(),
        }
    })
    .await;

    let client = reqwest::Client::new();

    let hit = fetch_similar_tracks_with_client(
        &client,
        &mock_url,
        &mock_url,
        "Some Artist",
        "Hit Track",
        Some("secret-key"),
    )
    .await;
    assert_eq!(hit.len(), 1);
    assert_eq!(hit[0].title, "Twin");
    assert_eq!(hit[0].source, "lastfm");

    let artist_hit = fetch_similar_tracks_with_client(
        &client,
        &mock_url,
        &mock_url,
        "ArtistFallback",
        "Empty Track",
        Some("secret-key"),
    )
    .await;
    assert_eq!(artist_hit.len(), 1);
    assert_eq!(artist_hit[0].artist, "Echo Artist");
    assert_eq!(artist_hit[0].source, "lastfm_artist");

    let lb_hit = fetch_similar_tracks_with_client(
        &client,
        &mock_url,
        &mock_url,
        "Portishead",
        "Roads",
        None,
    )
    .await;
    assert_eq!(lb_hit.len(), 1);
    assert_eq!(lb_hit[0].title, "LB Track");
    assert_eq!(lb_hit[0].source, "listenbrainz");

    {
        let reqs = requests.lock().expect("lock");
        assert!(reqs.iter().any(|r| r.path.contains("method=track.getSimilar")));
        assert!(reqs.iter().any(|r| r.path.starts_with("/mbid-mapping/json")));
        assert!(reqs
            .iter()
            .any(|r| r.path.starts_with("/similar-recordings/json")));
    }

    // Offline endpoint returns empty vec without erroring.
    let offline = fetch_similar_tracks_with_client(
        &client,
        "http://127.0.0.1:9",
        "http://127.0.0.1:9",
        "Artist",
        "Title",
        Some("secret-key"),
    )
    .await;
    assert!(offline.is_empty());
}
