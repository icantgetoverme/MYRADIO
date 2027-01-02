use std::collections::HashMap;
use std::f64::consts::PI;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use chrono::{Timelike, Utc};
use spotify_radio::audio_engine::hls_broadcaster::{
    default_sources, prune_hls_segments, spawn_broadcaster_with_options, stream_pcm_to_hls,
    BroadcasterOptions, NowPlayingEvent,
};
use spotify_radio::audio_engine::{CHANNELS, SAMPLE_RATE};
use spotify_radio::audio_sources::{AudioSource, ResolvedAudio, SourceError};
use spotify_radio::config::Config;
use spotify_radio::db;
use spotify_radio::radio_brain::CandidateTrack;
use sqlx::SqlitePool;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn new(label: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos();
        let nonce = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "spotify_radio_hls_test_{label}_{}_{nanos}_{nonce}",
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

fn test_config(hls_dir: &Path, music_dir: &Path, cache_dir: &Path) -> Config {
    Config {
        bind_addr: "127.0.0.1:0".to_owned(),
        database_url: "sqlite::memory:".to_owned(),
        admin_token: "test-token".to_owned(),
        local_music_dir: music_dir.to_string_lossy().into_owned(),
        hls_dir: hls_dir.to_string_lossy().into_owned(),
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
        audius_genres: Vec::new(),
    }
}

fn write_pcm16_wav(path: &Path, samples: &[f32], sample_rate: u32, channels: u16) {
    let data_bytes = (samples.len() * 2) as u32;
    let byte_rate = sample_rate * u32::from(channels) * 2;
    let block_align = channels * 2;
    let mut buf = Vec::with_capacity(44 + data_bytes as usize);
    buf.extend_from_slice(b"RIFF");
    buf.extend_from_slice(&(36 + data_bytes).to_le_bytes());
    buf.extend_from_slice(b"WAVE");
    buf.extend_from_slice(b"fmt ");
    buf.extend_from_slice(&16u32.to_le_bytes());
    buf.extend_from_slice(&1u16.to_le_bytes());
    buf.extend_from_slice(&channels.to_le_bytes());
    buf.extend_from_slice(&sample_rate.to_le_bytes());
    buf.extend_from_slice(&byte_rate.to_le_bytes());
    buf.extend_from_slice(&block_align.to_le_bytes());
    buf.extend_from_slice(&16u16.to_le_bytes());
    buf.extend_from_slice(b"data");
    buf.extend_from_slice(&data_bytes.to_le_bytes());
    for &s in samples {
        let q = (s.clamp(-1.0, 1.0) * i16::MAX as f32) as i16;
        buf.extend_from_slice(&q.to_le_bytes());
    }
    std::fs::write(path, buf).expect("write wav");
}

fn synth_sine_stereo(freq_hz: f64, duration_secs: f64, amp: f32) -> Vec<f32> {
    let frames = (duration_secs * SAMPLE_RATE as f64) as usize;
    let mut out = Vec::with_capacity(frames * CHANNELS);
    for frame in 0..frames {
        let t = frame as f64 / SAMPLE_RATE as f64;
        let sample = (2.0 * PI * freq_hz * t).sin() as f32 * amp;
        out.push(sample);
        out.push(sample);
    }
    out
}

async fn seed_track(
    pool: &SqlitePool,
    track_key: &str,
    title: &str,
    artist: &str,
    spotify_url: &str,
    played_at: &str,
) {
    sqlx::query(
        "INSERT INTO tracks (track_key, title, artist, spotify_url) VALUES (?, ?, ?, ?)",
    )
    .bind(track_key)
    .bind(title)
    .bind(artist)
    .bind(spotify_url)
    .execute(pool)
    .await
    .expect("insert track");

    sqlx::query(
        "INSERT INTO listens (played_at, track_key, ms_played, skipped) VALUES (?, ?, 180000, 0)",
    )
    .bind(played_at)
    .bind(track_key)
    .execute(pool)
    .await
    .expect("insert listen");
}

#[derive(Clone)]
enum FakeEntry {
    Ok(ResolvedAudio),
    Err(&'static str),
    None,
}

struct FakeAudioSource {
    entries: HashMap<String, FakeEntry>,
}

#[async_trait]
impl AudioSource for FakeAudioSource {
    async fn find(&self, candidate: &CandidateTrack) -> Result<Option<ResolvedAudio>, SourceError> {
        match self.entries.get(&candidate.track_key) {
            Some(FakeEntry::Ok(resolved)) => Ok(Some(resolved.clone())),
            Some(FakeEntry::Err(msg)) => Err(SourceError::UnexpectedResponse((*msg).to_owned())),
            Some(FakeEntry::None) | None => Ok(None),
        }
    }
}

fn fast_test_options() -> BroadcasterOptions {
    BroadcasterOptions {
        pace_realtime: false,
        max_segments: 15,
        retry_backoff: Duration::from_millis(40),
        // Use 128k in synthetic sine-wave tests so software AAC encode time does not skew
        // tight backoff-duration assertions; production default stays 320k.
        hls_bitrate: "128k".to_owned(),
        ..BroadcasterOptions::default()
    }
}

#[test]
fn prune_hls_segments_keeps_at_most_15_oldest_pruned_and_preserves_playlist() {
    let missing = Path::new("/tmp/spotify_radio_definitely_missing_hls_dir_999999");
    assert_eq!(prune_hls_segments(missing, 15).expect("missing dir ok"), 0);

    let dir = TempDirGuard::new("prune");
    assert_eq!(
        prune_hls_segments(dir.path(), 15).expect("empty dir ok"),
        0
    );

    let playlist = dir.path().join("index.m3u8");
    std::fs::write(&playlist, "#EXTM3U\n").expect("write playlist");

    // Create 20 .ts segments with deterministic names so oldest 5 are seg_000000..seg_000004.
    let base_time = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    for i in 0..20u64 {
        let seg_path = dir.path().join(format!("seg_{i:06}.ts"));
        let file = std::fs::File::create(&seg_path).expect("create seg");
        file.set_modified(base_time + Duration::from_secs(i))
            .expect("set mtime");
    }

    let removed = prune_hls_segments(dir.path(), 15).expect("prune succeeds");
    assert_eq!(removed, 5);
    assert!(playlist.exists(), "index.m3u8 must remain untouched");

    let mut remaining_ts: Vec<String> = std::fs::read_dir(dir.path())
        .expect("read dir")
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|name| name.ends_with(".ts"))
        .collect();
    remaining_ts.sort();

    assert_eq!(remaining_ts.len(), 15);
    assert_eq!(remaining_ts.first().map(String::as_str), Some("seg_000005.ts"));
    assert_eq!(remaining_ts.last().map(String::as_str), Some("seg_000019.ts"));
    assert_eq!(prune_hls_segments(dir.path(), 15).expect("idempotent"), 0);
}

#[tokio::test]
async fn real_ffmpeg_emits_hls_playlist_and_ts_segments() {
    let dir = TempDirGuard::new("ffmpeg_hls");
    let hls_dir = dir.path().join("hls");
    std::fs::create_dir_all(&hls_dir).expect("create hls dir");

    // Pre-seed 16 stale segments so we prove pruning + monotonic -start_number work together.
    let base_time = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    for i in 0..16u64 {
        let seg_path = hls_dir.join(format!("seg_{i:06}.ts"));
        let file = std::fs::File::create(&seg_path).expect("create stale seg");
        file.set_modified(base_time + Duration::from_secs(i))
            .expect("set mtime");
    }

    // 4.5 seconds of stereo 44.1 kHz sine produces >= 2 segments at 3s segment duration.
    let pcm = synth_sine_stereo(440.0, 4.5, 0.25);
    stream_pcm_to_hls(&hls_dir, &pcm, 15)
        .await
        .expect("ffmpeg HLS emission should succeed");

    let playlist_path = hls_dir.join("index.m3u8");
    let playlist = std::fs::read_to_string(&playlist_path).expect("index.m3u8 must exist");
    assert!(playlist.contains("#EXTM3U"), "playlist must start with #EXTM3U: {playlist}");
    assert!(playlist.contains(".ts"), "playlist must reference .ts segment(s): {playlist}");
    assert!(
        !playlist.contains("#EXT-X-ENDLIST"),
        "live playlist must omit #EXT-X-ENDLIST: {playlist}"
    );
    assert!(
        playlist.contains("seg_000016.ts"),
        "restart numbering should continue after existing segments: {playlist}"
    );

    let segments: Vec<PathBuf> = std::fs::read_dir(&hls_dir)
        .expect("read hls dir")
        .filter_map(|e| e.ok().map(|entry| entry.path()))
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("ts"))
        .collect();
    assert!(!segments.is_empty(), "expected at least one .ts segment");
    assert!(segments.len() <= 15, "expected <= 15 segments on disk, got {}", segments.len());
    let new_seg = hls_dir.join("seg_000016.ts");
    assert!(new_seg.exists(), "expected freshly encoded segment seg_000016.ts");
    assert!(
        std::fs::metadata(&new_seg).expect("stat new segment").len() > 0,
        "freshly encoded segment must be non-empty"
    );
}

#[tokio::test]
async fn broadcaster_emits_now_playing_events_updates_current_and_persists_state() {
    let dir = TempDirGuard::new("events");
    let hls_dir = dir.path().join("hls");
    let music_dir = dir.path().join("music");
    let cache_dir = dir.path().join("cache");
    std::fs::create_dir_all(&music_dir).expect("create music dir");

    let wav_a = music_dir.join("track_a.wav");
    let wav_b = music_dir.join("track_b.wav");
    write_pcm16_wav(&wav_a, &synth_sine_stereo(220.0, 0.5, 0.2), SAMPLE_RATE, 2);
    write_pcm16_wav(&wav_b, &synth_sine_stereo(330.0, 0.5, 0.2), SAMPLE_RATE, 2);

    let pool = db::init_pool("sqlite::memory:").await.expect("init db");
    let now = Utc::now();
    let hour_ts = format!(
        "{}-{:02}-{:02}T{:02}:10:00Z",
        chrono::Datelike::year(&now),
        chrono::Datelike::month(&now),
        chrono::Datelike::day(&now),
        now.hour()
    );
    seed_track(
        &pool,
        "trk_a",
        "Sunrise Loop",
        "Artist A",
        "https://open.spotify.com/track/4uLU6hMCjMI75M1A2tKUQC",
        &hour_ts,
    )
    .await;
    seed_track(
        &pool,
        "trk_b",
        "Midnight Echo",
        "Artist B",
        "https://open.spotify.com/track/2takcwOaAZWiXQijPHIx7B",
        &hour_ts,
    )
    .await;

    let mut entries = HashMap::new();
    entries.insert(
        "trk_a".to_owned(),
        FakeEntry::Ok(ResolvedAudio {
            path: wav_a,
            title: "Sunrise Loop".to_owned(),
            artist: "Artist A".to_owned(),
            source_kind: "local".to_owned(),
            source_ref: "local:a".to_owned(),
            isrc: None,
            spotify_url: Some("https://open.spotify.com/track/4uLU6hMCjMI75M1A2tKUQC".to_owned()),
            cover_url: Some("https://example.com/a.jpg".to_owned()),
            external_url: None,
        }),
    );
    entries.insert(
        "trk_b".to_owned(),
        FakeEntry::Ok(ResolvedAudio {
            path: wav_b,
            title: "Midnight Echo".to_owned(),
            artist: "Artist B".to_owned(),
            source_kind: "local".to_owned(),
            source_ref: "local:b".to_owned(),
            isrc: None,
            spotify_url: Some("https://open.spotify.com/track/2takcwOaAZWiXQijPHIx7B".to_owned()),
            cover_url: Some("https://example.com/b.jpg".to_owned()),
            external_url: None,
        }),
    );

    let config = test_config(&hls_dir, &music_dir, &cache_dir);
    assert_eq!(default_sources(&config).len(), 2);

    let handle = spawn_broadcaster_with_options(
        pool.clone(),
        config,
        vec![Arc::new(FakeAudioSource { entries })],
        fast_test_options(),
    );
    let mut rx = handle.subscribe();

    let first: NowPlayingEvent = tokio::time::timeout(Duration::from_secs(10), rx.recv())
        .await
        .expect("timed out waiting for first NowPlayingEvent")
        .expect("broadcast receive failed");
    let second: NowPlayingEvent = tokio::time::timeout(Duration::from_secs(10), rx.recv())
        .await
        .expect("timed out waiting for second NowPlayingEvent")
        .expect("broadcast receive failed");

    assert_ne!(first.track_key, second.track_key, "should transition to a distinct track");
    assert_eq!(first.source_kind, "local");
    assert_eq!(second.source_kind, "local");
    assert!(first.spotify_url.as_deref().is_some_and(|u| u.starts_with("https://open.spotify.com/track/")));
    assert!(chrono::DateTime::parse_from_rfc3339(&first.started_at).is_ok());

    let current = handle.current().expect("current() must be populated");
    assert_eq!(current.track_key, second.track_key);

    let (history_count,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM play_history")
        .fetch_one(&pool)
        .await
        .expect("query play_history");
    assert!(history_count >= 2, "expected at least 2 play_history rows, got {history_count}");

    let (analysis_count,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM audio_analysis")
        .fetch_one(&pool)
        .await
        .expect("query audio_analysis");
    assert!(analysis_count >= 2, "expected cached audio_analysis rows, got {analysis_count}");

    drop(rx);
    drop(handle);
    pool.close().await;
}

#[tokio::test]
async fn broadcaster_skips_failing_and_corrupt_candidates_cleanly() {
    let dir = TempDirGuard::new("skip_failures");
    let hls_dir = dir.path().join("hls");
    let music_dir = dir.path().join("music");
    let cache_dir = dir.path().join("cache");
    std::fs::create_dir_all(&music_dir).expect("create music dir");

    let corrupt_path = music_dir.join("corrupt.wav");
    std::fs::write(&corrupt_path, b"not a valid audio file").expect("write corrupt");

    let valid_path = music_dir.join("good.wav");
    write_pcm16_wav(&valid_path, &synth_sine_stereo(523.25, 0.5, 0.2), SAMPLE_RATE, 2);

    let pool = db::init_pool("sqlite::memory:").await.expect("init db");
    let now = Utc::now();
    let hour_ts = format!(
        "{}-{:02}-{:02}T{:02}:15:00Z",
        chrono::Datelike::year(&now),
        chrono::Datelike::month(&now),
        chrono::Datelike::day(&now),
        now.hour()
    );
    seed_track(
        &pool,
        "trk_err",
        "Broken Source",
        "Err Artist",
        "https://open.spotify.com/track/1111111111111111111111",
        &hour_ts,
    )
    .await;
    seed_track(
        &pool,
        "trk_corrupt",
        "Corrupt File",
        "Bad Artist",
        "https://open.spotify.com/track/2222222222222222222222",
        &hour_ts,
    )
    .await;
    seed_track(
        &pool,
        "trk_missing",
        "Missing Source",
        "None Artist",
        "https://open.spotify.com/track/4444444444444444444444",
        &hour_ts,
    )
    .await;
    seed_track(
        &pool,
        "trk_good",
        "Clean Signal",
        "Good Artist",
        "https://open.spotify.com/track/3333333333333333333333",
        &hour_ts,
    )
    .await;

    // Give broken/corrupt/missing tracks higher listen counts so the selector tries them first!
    for idx in 0..3 {
        let ts = format!(
            "{}-{:02}-{:02}T{:02}:2{idx}:00Z",
            chrono::Datelike::year(&now),
            chrono::Datelike::month(&now),
            chrono::Datelike::day(&now),
            now.hour()
        );
        sqlx::query("INSERT INTO listens (played_at, track_key, ms_played, skipped) VALUES (?, 'trk_err', 180000, 0)")
            .bind(&ts)
            .execute(&pool)
            .await
            .expect("boost trk_err");
        sqlx::query("INSERT INTO listens (played_at, track_key, ms_played, skipped) VALUES (?, 'trk_corrupt', 180000, 0)")
            .bind(&ts)
            .execute(&pool)
            .await
            .expect("boost trk_corrupt");
        sqlx::query("INSERT INTO listens (played_at, track_key, ms_played, skipped) VALUES (?, 'trk_missing', 180000, 0)")
            .bind(&ts)
            .execute(&pool)
            .await
            .expect("boost trk_missing");
    }

    let mut entries = HashMap::new();
    entries.insert("trk_err".to_owned(), FakeEntry::Err("boom upstream error"));
    entries.insert("trk_missing".to_owned(), FakeEntry::None);
    entries.insert(
        "trk_corrupt".to_owned(),
        FakeEntry::Ok(ResolvedAudio {
            path: corrupt_path,
            title: "Corrupt File".to_owned(),
            artist: "Bad Artist".to_owned(),
            source_kind: "local".to_owned(),
            source_ref: "local:corrupt".to_owned(),
            isrc: None,
            spotify_url: Some("https://open.spotify.com/track/2222222222222222222222".to_owned()),
            cover_url: None,
            external_url: None,
        }),
    );
    entries.insert(
        "trk_good".to_owned(),
        FakeEntry::Ok(ResolvedAudio {
            path: valid_path,
            title: "Clean Signal".to_owned(),
            artist: "Good Artist".to_owned(),
            source_kind: "local".to_owned(),
            source_ref: "local:good".to_owned(),
            isrc: None,
            spotify_url: Some("https://open.spotify.com/track/3333333333333333333333".to_owned()),
            cover_url: None,
            external_url: None,
        }),
    );

    let config = test_config(&hls_dir, &music_dir, &cache_dir);
    let handle = spawn_broadcaster_with_options(
        pool.clone(),
        config,
        vec![Arc::new(FakeAudioSource { entries })],
        fast_test_options(),
    );
    let mut rx = handle.subscribe();

    let event = tokio::time::timeout(Duration::from_secs(10), rx.recv())
        .await
        .expect("timed out waiting for valid fallback track")
        .expect("broadcast recv");
    assert_eq!(event.track_key, "trk_good");
    assert_eq!(event.title, "Clean Signal");

    let (failed_in_history,): (i64,) = sqlx::query_as(
        "SELECT COUNT(*) FROM play_history WHERE track_key IN ('trk_err', 'trk_corrupt', 'trk_missing')",
    )
    .fetch_one(&pool)
    .await
    .expect("query failed history");
    assert_eq!(failed_in_history, 0, "failed candidates must not be recorded in play_history");

    drop(rx);
    drop(handle);
    pool.close().await;
}

#[tokio::test]
async fn broadcaster_exercises_live_discovery_on_discovery_roll() {
    let dir = TempDirGuard::new("live_discovery");
    let hls_dir = dir.path().join("hls");
    let music_dir = dir.path().join("music");
    let cache_dir = dir.path().join("cache");
    std::fs::create_dir_all(&music_dir).expect("create music dir");

    let disc_wav = music_dir.join("discovery.wav");
    write_pcm16_wav(&disc_wav, &synth_sine_stereo(392.0, 0.5, 0.2), SAMPLE_RATE, 2);

    // Mock Last.fm track.getSimilar server.
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_srv = Arc::clone(&hits);
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock server");
    let addr = listener.local_addr().expect("local addr");
    let server = tokio::spawn(async move {
        let body = r#"{"similartracks":{"track":[{"name":"Discovery Track","artist":{"name":"Discovery Artist"},"match":"0.95"}]}}"#;
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            hits_srv.fetch_add(1, Ordering::Relaxed);
            let mut buf = [0u8; 2048];
            let _ = stream.read(&mut buf).await;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes()).await;
        }
    });

    let pool = db::init_pool("sqlite::memory:").await.expect("init db");
    let now = Utc::now();
    let hour_ts = format!(
        "{}-{:02}-{:02}T{:02}:05:00Z",
        chrono::Datelike::year(&now),
        chrono::Datelike::month(&now),
        chrono::Datelike::day(&now),
        now.hour()
    );
    seed_track(
        &pool,
        "trk_seed",
        "Seed Track",
        "Seed Artist",
        "https://open.spotify.com/track/4uLU6hMCjMI75M1A2tKUQC",
        &hour_ts,
    )
    .await;

    // Seed 7 prior plays so history_count % 10 == 7 (roll = 0.70 -> discovery slot!).
    for idx in 0..7 {
        sqlx::query("INSERT INTO play_history (track_key, played_at, mood, source_kind) VALUES ('trk_seed', ?, 'chill', 'local')")
            .bind(format!("2026-12-30T00:0{idx}:00Z"))
            .execute(&pool)
            .await
            .expect("seed history");
    }

    let mut entries = HashMap::new();
    entries.insert(
        "discovery:discovery-artist:discovery-track".to_owned(),
        FakeEntry::Ok(ResolvedAudio {
            path: disc_wav,
            title: "Discovery Track".to_owned(),
            artist: "Discovery Artist".to_owned(),
            source_kind: "audius".to_owned(),
            source_ref: "audius:disc1".to_owned(),
            isrc: None,
            spotify_url: Some("https://open.spotify.com/track/5555555555555555555555".to_owned()),
            cover_url: Some("https://example.com/disc.jpg".to_owned()),
            external_url: None,
        }),
    );

    let mut config = test_config(&hls_dir, &music_dir, &cache_dir);
    config.lastfm_api_key = Some("mock-lastfm-key".to_owned());

    let mut opts = fast_test_options();
    let base = format!("http://{addr}");
    opts.lastfm_base_url = Some(base.clone());
    opts.listenbrainz_base_url = Some(base);

    let handle = spawn_broadcaster_with_options(
        pool.clone(),
        config,
        vec![Arc::new(FakeAudioSource { entries })],
        opts,
    );
    let mut rx = handle.subscribe();

    let event = tokio::time::timeout(Duration::from_secs(10), rx.recv())
        .await
        .expect("timed out waiting for discovery track")
        .expect("broadcast recv");

    assert!(
        hits.load(Ordering::Relaxed) >= 1,
        "expected broadcaster to invoke discovery HTTP endpoint on discovery roll"
    );
    assert_eq!(event.track_key, "discovery:discovery-artist:discovery-track");
    assert_eq!(event.title, "Discovery Track");
    assert_eq!(event.artist, "Discovery Artist");
    assert_eq!(event.source_kind, "audius");

    // Verify resolved discovery track and spotify_url were cached back into SQLite `tracks`.
    let (cached_url,): (Option<String>,) =
        sqlx::query_as("SELECT spotify_url FROM tracks WHERE track_key = ?")
            .bind(&event.track_key)
            .fetch_one(&pool)
            .await
            .expect("query cached discovery track");
    assert_eq!(
        cached_url.as_deref(),
        Some("https://open.spotify.com/track/5555555555555555555555")
    );

    server.abort();
    drop(rx);
    drop(handle);
    pool.close().await;
}

#[tokio::test]
async fn broadcaster_handles_empty_catalog_without_panicking_or_spinning() {
    let dir = TempDirGuard::new("empty_catalog");
    let config = test_config(
        &dir.path().join("hls"),
        &dir.path().join("music"),
        &dir.path().join("cache"),
    );
    let pool = db::init_pool("sqlite::memory:").await.expect("init db");

    let handle = spawn_broadcaster_with_options(
        pool.clone(),
        config,
        Vec::new(),
        fast_test_options(),
    );
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(handle.current().is_none());

    drop(handle);
    pool.close().await;
}

struct GatedAudioSource {
    fast_entries: HashMap<String, ResolvedAudio>,
    gated_key: String,
    gated_resolved: ResolvedAudio,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

#[async_trait]
impl AudioSource for GatedAudioSource {
    async fn find(&self, candidate: &CandidateTrack) -> Result<Option<ResolvedAudio>, SourceError> {
        if candidate.track_key == self.gated_key {
            self.entered.notify_one();
            self.release.notified().await;
            return Ok(Some(self.gated_resolved.clone()));
        }
        Ok(self.fast_entries.get(&candidate.track_key).cloned())
    }
}

#[tokio::test]
async fn broadcaster_slow_source_does_not_stall_current_playback() {
    let dir = TempDirGuard::new("slow_source");
    let hls_dir = dir.path().join("hls");
    let music_dir = dir.path().join("music");
    let cache_dir = dir.path().join("cache");
    std::fs::create_dir_all(&music_dir).expect("create music dir");

    // 8.0s Track A comfortably crosses multiple -hls_time 3 boundaries so ffmpeg flushes
    // index.m3u8 + seg_000000.ts while stdin remains open (even on newer ffmpeg muxers).
    let wav_a = music_dir.join("fast_a.wav");
    let wav_b = music_dir.join("slow_b.wav");
    write_pcm16_wav(&wav_a, &synth_sine_stereo(220.0, 8.0, 0.2), SAMPLE_RATE, 2);
    write_pcm16_wav(&wav_b, &synth_sine_stereo(330.0, 0.5, 0.2), SAMPLE_RATE, 2);

    let pool = db::init_pool("sqlite::memory:").await.expect("init db");
    let now = Utc::now();
    let hour_ts = format!(
        "{}-{:02}-{:02}T{:02}:10:00Z",
        chrono::Datelike::year(&now),
        chrono::Datelike::month(&now),
        chrono::Datelike::day(&now),
        now.hour()
    );
    seed_track(
        &pool,
        "trk_fast_a",
        "Fast Track A",
        "Artist A",
        "https://open.spotify.com/track/4uLU6hMCjMI75M1A2tKUQC",
        &hour_ts,
    )
    .await;
    seed_track(
        &pool,
        "trk_slow_b",
        "Slow Track B",
        "Artist B",
        "https://open.spotify.com/track/2takcwOaAZWiXQijPHIx7B",
        &hour_ts,
    )
    .await;
    // Boost trk_fast_a so it is always selected before trk_slow_b.
    sqlx::query(
        "INSERT INTO listens (played_at, track_key, ms_played, skipped) VALUES (?, 'trk_fast_a', 180000, 0)",
    )
    .bind(format!(
        "{}-{:02}-{:02}T{:02}:11:00Z",
        chrono::Datelike::year(&now),
        chrono::Datelike::month(&now),
        chrono::Datelike::day(&now),
        now.hour()
    ))
    .execute(&pool)
    .await
    .expect("boost fast track");

    let mut fast_entries = HashMap::new();
    fast_entries.insert(
        "trk_fast_a".to_owned(),
        ResolvedAudio {
            path: wav_a,
            title: "Fast Track A".to_owned(),
            artist: "Artist A".to_owned(),
            source_kind: "local".to_owned(),
            source_ref: "local:fast_a".to_owned(),
            isrc: None,
            spotify_url: Some("https://open.spotify.com/track/4uLU6hMCjMI75M1A2tKUQC".to_owned()),
            cover_url: None,
            external_url: None,
        },
    );

    let entered_b = Arc::new(Notify::new());
    let release_b = Arc::new(Notify::new());
    let source = Arc::new(GatedAudioSource {
        fast_entries,
        gated_key: "trk_slow_b".to_owned(),
        gated_resolved: ResolvedAudio {
            path: wav_b,
            title: "Slow Track B".to_owned(),
            artist: "Artist B".to_owned(),
            source_kind: "local".to_owned(),
            source_ref: "local:slow_b".to_owned(),
            isrc: None,
            spotify_url: Some("https://open.spotify.com/track/2takcwOaAZWiXQijPHIx7B".to_owned()),
            cover_url: None,
            external_url: None,
        },
        entered: Arc::clone(&entered_b),
        release: Arc::clone(&release_b),
    });

    let handle = spawn_broadcaster_with_options(
        pool.clone(),
        test_config(&hls_dir, &music_dir, &cache_dir),
        vec![source],
        fast_test_options(),
    );
    let mut rx = handle.subscribe();

    let first = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("Track A must announce while Track B is blocked")
        .expect("broadcast recv");
    assert_eq!(first.track_key, "trk_fast_a");

    // Confirm background worker actually entered Track B's blocked source fetch.
    tokio::time::timeout(Duration::from_secs(5), entered_b.notified())
        .await
        .expect("worker must prefetch Track B concurrently");

    // Track A's PCM must flow into ffmpeg and produce HLS output while Track B is STILL blocked.
    let playlist_path = hls_dir.join("index.m3u8");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut segment_ready = false;
    while tokio::time::Instant::now() < deadline {
        if playlist_path.exists() {
            let has_non_empty_ts = std::fs::read_dir(&hls_dir)
                .ok()
                .into_iter()
                .flatten()
                .filter_map(|e| e.ok().map(|entry| entry.path()))
                .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("ts"))
                .any(|p| std::fs::metadata(p).is_ok_and(|m| m.len() > 0));
            if has_non_empty_ts {
                segment_ready = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        segment_ready,
        "Track A must emit HLS index.m3u8 + non-empty .ts while Track B fetch is still blocked"
    );

    // Unblock Track B and confirm smooth progression.
    release_b.notify_one();
    let second = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("Track B should announce after unblocking")
        .expect("broadcast recv");
    assert_eq!(second.track_key, "trk_slow_b");

    drop(rx);
    drop(handle);
    pool.close().await;
}

#[cfg(unix)]
#[tokio::test]
async fn broadcaster_mid_track_ffmpeg_crash_respawns_without_double_backoff_or_phantom_announce() {
    use std::os::unix::fs::PermissionsExt;

    let dir = TempDirGuard::new("ffmpeg_restart");
    let hls_dir = dir.path().join("hls");
    let music_dir = dir.path().join("music");
    let cache_dir = dir.path().join("cache");
    std::fs::create_dir_all(&music_dir).expect("create music dir");

    // 4.0s WAVs guarantee BrokenPipe on invocation #1 (> 64 KiB pipe) and full HLS output on #2.
    let wav_a = music_dir.join("crash_a.wav");
    let wav_b = music_dir.join("crash_b.wav");
    write_pcm16_wav(&wav_a, &synth_sine_stereo(261.63, 4.0, 0.2), SAMPLE_RATE, 2);
    write_pcm16_wav(&wav_b, &synth_sine_stereo(392.0, 4.0, 0.2), SAMPLE_RATE, 2);

    let count_file = dir.path().join("ffmpeg_invocations.log");
    let wrapper = dir.path().join("fake_ffmpeg.sh");
    let script = format!(
        "#!/bin/sh\necho x >> \"{}\"\nCOUNT=$(wc -l < \"{}\")\nif [ \"$COUNT\" -eq 1 ]; then\n  head -c 4096 >/dev/null\n  exit 1\nfi\nexec ffmpeg \"$@\"\n",
        count_file.display(),
        count_file.display()
    );
    std::fs::write(&wrapper, script).expect("write wrapper script");
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755))
        .expect("chmod wrapper");

    let pool = db::init_pool("sqlite::memory:").await.expect("init db");
    let now = Utc::now();
    let hour_ts = format!(
        "{}-{:02}-{:02}T{:02}:10:00Z",
        chrono::Datelike::year(&now),
        chrono::Datelike::month(&now),
        chrono::Datelike::day(&now),
        now.hour()
    );
    seed_track(
        &pool,
        "trk_crash_a",
        "Crash Track A",
        "Artist A",
        "https://open.spotify.com/track/4uLU6hMCjMI75M1A2tKUQC",
        &hour_ts,
    )
    .await;
    seed_track(
        &pool,
        "trk_crash_b",
        "Recovery Track B",
        "Artist B",
        "https://open.spotify.com/track/2takcwOaAZWiXQijPHIx7B",
        &hour_ts,
    )
    .await;
    sqlx::query(
        "INSERT INTO listens (played_at, track_key, ms_played, skipped) VALUES (?, 'trk_crash_a', 180000, 0)",
    )
    .bind(format!(
        "{}-{:02}-{:02}T{:02}:11:00Z",
        chrono::Datelike::year(&now),
        chrono::Datelike::month(&now),
        chrono::Datelike::day(&now),
        now.hour()
    ))
    .execute(&pool)
    .await
    .expect("boost track A");

    let mut entries = HashMap::new();
    entries.insert(
        "trk_crash_a".to_owned(),
        FakeEntry::Ok(ResolvedAudio {
            path: wav_a,
            title: "Crash Track A".to_owned(),
            artist: "Artist A".to_owned(),
            source_kind: "local".to_owned(),
            source_ref: "local:crash_a".to_owned(),
            isrc: None,
            spotify_url: Some("https://open.spotify.com/track/4uLU6hMCjMI75M1A2tKUQC".to_owned()),
            cover_url: None,
            external_url: None,
        }),
    );
    entries.insert(
        "trk_crash_b".to_owned(),
        FakeEntry::Ok(ResolvedAudio {
            path: wav_b,
            title: "Recovery Track B".to_owned(),
            artist: "Artist B".to_owned(),
            source_kind: "local".to_owned(),
            source_ref: "local:crash_b".to_owned(),
            isrc: None,
            spotify_url: Some("https://open.spotify.com/track/2takcwOaAZWiXQijPHIx7B".to_owned()),
            cover_url: None,
            external_url: None,
        }),
    );

    let mut opts = fast_test_options();
    opts.retry_backoff = Duration::from_millis(450);
    opts.ffmpeg_bin = wrapper.to_string_lossy().into_owned();

    let handle = spawn_broadcaster_with_options(
        pool.clone(),
        test_config(&hls_dir, &music_dir, &cache_dir),
        vec![Arc::new(FakeAudioSource { entries })],
        opts,
    );
    let mut rx = handle.subscribe();

    let first = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("timed out waiting for Track A")
        .expect("broadcast recv");
    assert_eq!(first.track_key, "trk_crash_a");
    let t_first = tokio::time::Instant::now();

    let second = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("timed out waiting for Track B after respawn")
        .expect("broadcast recv");
    let elapsed_to_second = t_first.elapsed();
    assert_eq!(second.track_key, "trk_crash_b");

    // Single backoff is 450ms; double backoff would take >= 900ms.
    assert!(
        elapsed_to_second < Duration::from_millis(820),
        "mid-track ffmpeg restart should not double-backoff (elapsed: {elapsed_to_second:?})"
    );

    let invocations = std::fs::read_to_string(&count_file)
        .expect("invocation log must exist")
        .lines()
        .count();
    assert!(invocations >= 2, "expected ffmpeg respawn (>= 2 invocations), got {invocations}");

    // Track B's intro must not have been skipped: invocation #2 should emit index.m3u8 + .ts.
    let playlist_path = hls_dir.join("index.m3u8");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut has_segment = false;
    while tokio::time::Instant::now() < deadline {
        if playlist_path.exists() {
            has_segment = std::fs::read_dir(&hls_dir)
                .ok()
                .into_iter()
                .flatten()
                .filter_map(|e| e.ok().map(|entry| entry.path()))
                .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("ts"))
                .any(|p| std::fs::metadata(p).is_ok_and(|m| m.len() > 0));
            if has_segment {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(has_segment, "respawned ffmpeg should emit valid .ts segment from Track B");

    let (b_plays,): (i64,) = sqlx::query_as(
        "SELECT COUNT(*) FROM play_history WHERE track_key = 'trk_crash_b'",
    )
    .fetch_one(&pool)
    .await
    .expect("query track B history");
    assert_eq!(b_plays, 1, "Track B must not be phantom/double announced on restart");

    drop(rx);
    drop(handle);
    pool.close().await;
}

#[tokio::test]
async fn broadcaster_tries_second_discovery_candidate_when_first_fails() {
    let dir = TempDirGuard::new("discovery_second");
    let hls_dir = dir.path().join("hls");
    let music_dir = dir.path().join("music");
    let cache_dir = dir.path().join("cache");
    std::fs::create_dir_all(&music_dir).expect("create music dir");

    let seed_wav = music_dir.join("seed.wav");
    let disc2_wav = music_dir.join("disc2.wav");
    write_pcm16_wav(&seed_wav, &synth_sine_stereo(220.0, 0.5, 0.2), SAMPLE_RATE, 2);
    write_pcm16_wav(&disc2_wav, &synth_sine_stereo(440.0, 0.5, 0.2), SAMPLE_RATE, 2);

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock server");
    let addr = listener.local_addr().expect("local addr");
    let server = tokio::spawn(async move {
        let body = r#"{"similartracks":{"track":[{"name":"Dead Discovery","artist":{"name":"Artist One"},"match":"0.99"},{"name":"Live Discovery","artist":{"name":"Artist Two"},"match":"0.90"}]}}"#;
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let mut buf = [0u8; 2048];
            let _ = stream.read(&mut buf).await;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes()).await;
        }
    });

    let pool = db::init_pool("sqlite::memory:").await.expect("init db");
    let now = Utc::now();
    let hour_ts = format!(
        "{}-{:02}-{:02}T{:02}:05:00Z",
        chrono::Datelike::year(&now),
        chrono::Datelike::month(&now),
        chrono::Datelike::day(&now),
        now.hour()
    );
    seed_track(
        &pool,
        "trk_seed",
        "Seed Track",
        "Seed Artist",
        "https://open.spotify.com/track/4uLU6hMCjMI75M1A2tKUQC",
        &hour_ts,
    )
    .await;

    // 7 plays -> history_count % 10 == 7 -> discovery roll 0.70.
    for idx in 0..7 {
        sqlx::query("INSERT INTO play_history (track_key, played_at, mood, source_kind) VALUES ('trk_seed', ?, 'chill', 'local')")
            .bind(format!("2026-12-30T00:0{idx}:00Z"))
            .execute(&pool)
            .await
            .expect("seed history");
    }

    let mut entries = HashMap::new();
    // Seed favorite IS playable, so falling back directly to favorites would pick trk_seed.
    entries.insert(
        "trk_seed".to_owned(),
        FakeEntry::Ok(ResolvedAudio {
            path: seed_wav,
            title: "Seed Track".to_owned(),
            artist: "Seed Artist".to_owned(),
            source_kind: "local".to_owned(),
            source_ref: "local:seed".to_owned(),
            isrc: None,
            spotify_url: Some("https://open.spotify.com/track/4uLU6hMCjMI75M1A2tKUQC".to_owned()),
            cover_url: None,
            external_url: None,
        }),
    );
    entries.insert(
        "discovery:artist-one:dead-discovery".to_owned(),
        FakeEntry::None,
    );
    entries.insert(
        "discovery:artist-two:live-discovery".to_owned(),
        FakeEntry::Ok(ResolvedAudio {
            path: disc2_wav,
            title: "Live Discovery".to_owned(),
            artist: "Artist Two".to_owned(),
            source_kind: "audius".to_owned(),
            source_ref: "audius:disc2".to_owned(),
            isrc: None,
            spotify_url: Some("https://open.spotify.com/track/6666666666666666666666".to_owned()),
            cover_url: None,
            external_url: None,
        }),
    );

    let mut config = test_config(&hls_dir, &music_dir, &cache_dir);
    config.lastfm_api_key = Some("mock-lastfm-key".to_owned());

    let mut opts = fast_test_options();
    let base = format!("http://{addr}");
    opts.lastfm_base_url = Some(base.clone());
    opts.listenbrainz_base_url = Some(base);

    let handle = spawn_broadcaster_with_options(
        pool.clone(),
        config,
        vec![Arc::new(FakeAudioSource { entries })],
        opts,
    );
    let mut rx = handle.subscribe();

    let event = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("timed out waiting for discovery #2")
        .expect("broadcast recv");
    assert_eq!(event.track_key, "discovery:artist-two:live-discovery");
    assert_eq!(event.title, "Live Discovery");
    assert_eq!(event.artist, "Artist Two");

    server.abort();
    drop(rx);
    drop(handle);
    pool.close().await;
}
