use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use spotify_radio::audio_sources::audius::{evict_cache_lru, AudiusSource};
use spotify_radio::audio_sources::identity::{
    resolve_spotify_url_with_endpoints, IdentityEndpoints,
};
use spotify_radio::audio_sources::local::LocalLibrarySource;
use spotify_radio::audio_sources::{AudioSource, ResolvedAudio, SourceError};
use spotify_radio::radio_brain::CandidateTrack;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

static TEST_DIR_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(prefix: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos();
        let seq = TEST_DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "spotify-radio-{prefix}-{}-{nanos}-{seq}",
            std::process::id()
        ));
        fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn candidate(title: &str, artist: &str, isrc: Option<&str>) -> CandidateTrack {
    CandidateTrack {
        track_key: format!("{}:{}", artist.to_lowercase(), title.to_lowercase()),
        title: title.to_owned(),
        artist: artist.to_owned(),
        spotify_url: None,
        cover_url: None,
        isrc: isrc.map(str::to_owned),
        source_kind: None,
        source_ref: None,
        mood_label: "Night Drive".to_owned(),
        is_discovery: false,
    }
}

fn generate_audio_fixture(path: &Path, metadata: &[(&str, &str)]) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).expect("create fixture parent dir");
    }
    let mut cmd = Command::new("ffmpeg");
    cmd.args([
        "-v",
        "error",
        "-y",
        "-f",
        "lavfi",
        "-i",
        "sine=frequency=440:duration=0.3",
        "-ar",
        "44100",
        "-ac",
        "1",
    ]);
    for (key, value) in metadata {
        cmd.arg("-metadata").arg(format!("{key}={value}"));
    }
    cmd.arg(path);
    let output = cmd.output().expect("ffmpeg should be available");
    assert!(
        output.status.success(),
        "ffmpeg failed for {}: {}",
        path.display(),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn set_mtime(path: &Path, secs_since_epoch: u64) {
    let file = OpenOptions::new()
        .write(true)
        .open(path)
        .expect("open file to set mtime");
    file.set_modified(UNIX_EPOCH + Duration::from_secs(secs_since_epoch))
        .expect("set mtime");
}

#[derive(Debug, Clone)]
struct RecordedRequest {
    method: String,
    path: String,
    user_agent: Option<String>,
}

#[derive(Debug, Clone)]
struct MockResponse {
    status: u16,
    reason: &'static str,
    headers: Vec<(&'static str, String)>,
    body: Vec<u8>,
}

impl MockResponse {
    fn json(status: u16, reason: &'static str, body: impl Into<String>) -> Self {
        Self {
            status,
            reason,
            headers: vec![("Content-Type", "application/json".to_owned())],
            body: body.into().into_bytes(),
        }
    }

    fn bytes(status: u16, reason: &'static str, content_type: &str, body: Vec<u8>) -> Self {
        Self {
            status,
            reason,
            headers: vec![("Content-Type", content_type.to_owned())],
            body,
        }
    }

    fn redirect(location: impl Into<String>) -> Self {
        Self {
            status: 302,
            reason: "Found",
            headers: vec![("Location", location.into())],
            body: Vec::new(),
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

                let mut user_agent = None;
                for line in lines {
                    if let Some((name, val)) = line.split_once(':') {
                        if name.trim().eq_ignore_ascii_case("user-agent") {
                            user_agent = Some(val.trim().to_owned());
                        }
                    }
                }

                let req = RecordedRequest {
                    method,
                    path,
                    user_agent,
                };
                recorded.lock().expect("lock requests").push(req.clone());

                let resp = handler(&req);
                let is_chunked = resp
                    .headers
                    .iter()
                    .any(|(name, value)| {
                        name.eq_ignore_ascii_case("transfer-encoding")
                            && value.eq_ignore_ascii_case("chunked")
                    });
                let mut head = if is_chunked {
                    format!(
                        "HTTP/1.1 {} {}\r\nConnection: close\r\n",
                        resp.status, resp.reason
                    )
                } else {
                    format!(
                        "HTTP/1.1 {} {}\r\nContent-Length: {}\r\nConnection: close\r\n",
                        resp.status,
                        resp.reason,
                        resp.body.len()
                    )
                };
                for (name, value) in resp.headers {
                    head.push_str(&format!("{name}: {value}\r\n"));
                }
                head.push_str("\r\n");

                let _ = socket.write_all(head.as_bytes()).await;
                if is_chunked {
                    let chunk_head = format!("{:x}\r\n", resp.body.len());
                    let _ = socket.write_all(chunk_head.as_bytes()).await;
                    let _ = socket.write_all(&resp.body).await;
                    let _ = socket.write_all(b"\r\n0\r\n\r\n").await;
                } else {
                    let _ = socket.write_all(&resp.body).await;
                }
                let _ = socket.shutdown().await;
            });
        }
    });

    (format!("http://{addr}"), requests)
}

#[tokio::test]
async fn local_library_matches_embedded_tags_isrc_and_skips_corrupt_files() {
    let dir = TempDir::new("local-tags");
    let mp3_path = dir.path().join("sub").join("tagged_track.mp3");
    let flac_path = dir.path().join("flac_track.flac");
    let corrupt_path = dir.path().join("Bad Artist - Bad Song.mp3");

    generate_audio_fixture(
        &mp3_path,
        &[
            ("title", "Midnight City"),
            ("artist", "M83"),
            ("TSRC", "FR8Q11100123"),
        ],
    );
    generate_audio_fixture(
        &flac_path,
        &[
            ("title", "Genesis"),
            ("artist", "Justice"),
            ("ISRC", "FRZ110700010"),
        ],
    );
    fs::write(&corrupt_path, b"not valid audio data").expect("write corrupt file");

    let source = LocalLibrarySource::new(dir.path().to_path_buf());

    let matched = source
        .find(&candidate("midnight city", "m83", None))
        .await
        .expect("scan should succeed")
        .expect("tagged mp3 should match");
    assert_eq!(matched.path, mp3_path);
    assert_eq!(matched.source_kind, "local");
    assert_eq!(matched.title, "Midnight City");
    assert_eq!(matched.artist, "M83");
    assert_eq!(matched.isrc.as_deref(), Some("FR8Q11100123"));

    let by_isrc = source
        .find(&candidate("Different Title", "Different Artist", Some("fr-z11-07-00010")))
        .await
        .expect("scan should succeed")
        .expect("tagged flac should match by normalized ISRC");
    assert_eq!(by_isrc.path, flac_path);
    assert_eq!(by_isrc.isrc.as_deref(), Some("FRZ110700010"));

    let corrupt = source
        .find(&candidate("Bad Song", "Bad Artist", None))
        .await
        .expect("corrupt file must not fail scan");
    assert!(corrupt.is_none(), "corrupt file should be skipped");
}

#[tokio::test]
async fn local_library_falls_back_to_filename_and_handles_missing_dir() {
    let dir = TempDir::new("local-filename");
    let ogg_path = dir.path().join("Boards of Canada - Roygbiv.ogg");
    let m4a_path = dir.path().join("Intro.m4a");
    let wrong_artist_path = dir.path().join("Tagged Wrong Artist.mp3");

    generate_audio_fixture(&ogg_path, &[]);
    generate_audio_fixture(&m4a_path, &[]);
    generate_audio_fixture(
        &wrong_artist_path,
        &[("title", "Same Title"), ("artist", "Other Artist")],
    );

    let source = LocalLibrarySource::new(dir.path().to_path_buf());

    let ogg_match = source
        .find(&candidate("roygbiv", "boards of canada", None))
        .await
        .expect("scan should succeed")
        .expect("filename Artist - Title.ogg should match");
    assert_eq!(ogg_match.path, ogg_path);
    assert_eq!(ogg_match.artist, "Boards of Canada");
    assert_eq!(ogg_match.title, "Roygbiv");

    let title_only_match = source
        .find(&candidate("Intro", "Some Artist", None))
        .await
        .expect("scan should succeed")
        .expect("title-only filename should match when artist tag absent");
    assert_eq!(title_only_match.path, m4a_path);

    let mismatch = source
        .find(&candidate("Same Title", "Requested Artist", None))
        .await
        .expect("scan should succeed");
    assert!(
        mismatch.is_none(),
        "file with conflicting artist tag must not match"
    );

    let missing_dir = LocalLibrarySource::new(dir.path().join("does-not-exist"));
    assert_eq!(
        missing_dir
            .find(&candidate("Anything", "Anyone", None))
            .await
            .expect("missing dir should return Ok(None)"),
        None
    );
}

#[test]
fn lru_eviction_removes_oldest_and_keeps_fresh_part_files_while_cleaning_stale_parts() {
    let dir = TempDir::new("lru");
    let a = dir.path().join("audius-a.mp3");
    let b = dir.path().join("audius-b.mp3");
    let c = dir.path().join("audius-c.mp3");
    let fresh_part = dir.path().join("audius-d.fresh.part");
    let stale_part = dir.path().join("audius-e.stale.part");

    fs::write(&a, vec![1u8; 100]).unwrap();
    fs::write(&b, vec![2u8; 100]).unwrap();
    fs::write(&c, vec![3u8; 100]).unwrap();
    fs::write(&fresh_part, vec![4u8; 50]).unwrap();
    fs::write(&stale_part, vec![5u8; 50]).unwrap();

    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    set_mtime(&stale_part, now_secs.saturating_sub(11 * 60));
    set_mtime(&fresh_part, now_secs);
    set_mtime(&a, 100);
    set_mtime(&b, 200);
    set_mtime(&c, 300);

    let evicted = evict_cache_lru(dir.path(), 200).expect("evict should succeed");
    assert_eq!(evicted, 100);
    assert!(!a.exists(), "oldest file should be evicted");
    assert!(b.exists(), "middle file should remain");
    assert!(c.exists(), "newest file should remain");
    assert!(fresh_part.exists(), "recent in-flight .part file must be preserved");
    assert!(!stale_part.exists(), "stale .part file older than 10m must be removed");

    let evicted_zero = evict_cache_lru(dir.path(), 0).expect("max_bytes=0 must not panic");
    assert_eq!(evicted_zero, 200);
    assert!(!b.exists());
    assert!(!c.exists());
    assert!(fresh_part.exists());
}

#[tokio::test]
async fn audius_source_searches_follows_redirect_caches_atomically_and_evicts_lru() {
    let cache_dir = TempDir::new("audius-cache");
    let old_file = cache_dir.path().join("audius-old.mp3");
    fs::write(&old_file, vec![0u8; 200]).unwrap();
    set_mtime(&old_file, 100);

    let audio_bytes = vec![7u8; 512];
    let audio_payload = audio_bytes.clone();

    let (base_url, requests) = spawn_mock_server(move |req| {
        if req.path.starts_with("/v1/tracks/search") {
            MockResponse::json(
                200,
                "OK",
                serde_json::json!({
                    "data": [{
                        "id": "Track_01",
                        "title": "Neon Drift",
                        "user": { "name": "Synth Wave", "handle": "synthwave" },
                        "permalink": "/synthwave/neon-drift",
                        "artwork": { "480x480": "https://cdn.example/cover.jpg" },
                        "is_streamable": true
                    }]
                })
                .to_string(),
            )
        } else if req.path.starts_with("/v1/tracks/Track_01/stream") {
            MockResponse::redirect("/cdn/audio/Track_01")
        } else if req.path == "/cdn/audio/Track_01" {
            MockResponse::bytes(200, "OK", "audio/mpeg", audio_payload.clone())
        } else {
            MockResponse::json(404, "Not Found", "{}")
        }
    })
    .await;

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let source = AudiusSource::with_client_and_base_url(
        client,
        &base_url,
        cache_dir.path().to_path_buf(),
        600,
    );

    let first = source
        .find(&candidate("Neon Drift", "Synth Wave", None))
        .await
        .expect("audius find should succeed")
        .expect("audius track should match");
    assert_eq!(first.source_kind, "audius");
    assert_eq!(first.source_ref, "Track_01");
    assert_eq!(
        first.external_url.as_deref(),
        Some("https://audius.co/synthwave/neon-drift")
    );
    assert_eq!(first.cover_url.as_deref(), Some("https://cdn.example/cover.jpg"));
    assert_eq!(fs::read(&first.path).unwrap(), audio_bytes);
    assert!(!old_file.exists(), "old cache file should be evicted to stay <= 600 bytes");

    let leftover_parts: Vec<_> = fs::read_dir(cache_dir.path())
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.path().extension().and_then(|s| s.to_str()) == Some("part"))
        .collect();
    assert!(leftover_parts.is_empty(), "no .part files may remain after download");

    set_mtime(&first.path, 50);
    let second = source
        .find(&candidate("Neon Drift", "Synth Wave", None))
        .await
        .expect("cached find should succeed")
        .expect("cached track should match");
    assert_eq!(second.path, first.path);

    let updated_mtime = fs::metadata(&second.path).unwrap().modified().unwrap();
    assert!(
        updated_mtime > UNIX_EPOCH + Duration::from_secs(50),
        "cache hit must touch mtime for LRU"
    );

    let recorded = requests.lock().unwrap();
    assert!(
        recorded.iter().all(|r| r.method == "GET"),
        "all Audius requests should be GET"
    );
    let stream_hits = recorded
        .iter()
        .filter(|r| r.path.starts_with("/v1/tracks/Track_01/stream"))
        .count();
    let cdn_hits = recorded
        .iter()
        .filter(|r| r.path == "/cdn/audio/Track_01")
        .count();
    assert_eq!(stream_hits, 1, "cache hit must not re-fetch stream");
    assert_eq!(cdn_hits, 1, "cache hit must not re-download audio");
}

#[tokio::test]
async fn audius_source_handles_failed_download_api_error_and_traversal_id() {
    let cache_dir = TempDir::new("audius-errors");

    let (fail_stream_url, _) = spawn_mock_server(|req| {
        if req.path.starts_with("/v1/tracks/search") {
            MockResponse::json(
                200,
                "OK",
                serde_json::json!({
                    "data": [{
                        "id": "BadStream",
                        "title": "Echoes",
                        "user": { "name": "Artist", "handle": "artist" },
                        "is_streamable": true
                    }]
                })
                .to_string(),
            )
        } else {
            MockResponse::json(500, "Internal Server Error", "{}")
        }
    })
    .await;

    let client = reqwest::Client::new();
    let fail_source = AudiusSource::with_client_and_base_url(
        client.clone(),
        &fail_stream_url,
        cache_dir.path().to_path_buf(),
        1024,
    );
    assert_eq!(
        fail_source
            .find(&candidate("Echoes", "Artist", None))
            .await
            .expect("failed stream should degrade cleanly"),
        None
    );
    assert!(
        fs::read_dir(cache_dir.path()).unwrap().next().is_none(),
        "failed stream must not leave temp files"
    );

    let (offline_url, _) =
        spawn_mock_server(|_| MockResponse::json(503, "Service Unavailable", "{}")).await;
    let offline_source = AudiusSource::with_client_and_base_url(
        client.clone(),
        &offline_url,
        cache_dir.path().to_path_buf(),
        1024,
    );
    assert_eq!(
        offline_source
            .find(&candidate("Echoes", "Artist", None))
            .await
            .expect("API outage should degrade cleanly"),
        None
    );

    let (traversal_url, _) = spawn_mock_server(|_| {
        MockResponse::json(
            200,
            "OK",
            serde_json::json!({
                "data": [{
                    "id": "../../etc/passwd",
                    "title": "Trap",
                    "user": { "name": "Mallory", "handle": "mallory" },
                    "is_streamable": true
                }]
            })
            .to_string(),
        )
    })
    .await;
    let traversal_source = AudiusSource::with_client_and_base_url(
        client,
        &traversal_url,
        cache_dir.path().to_path_buf(),
        1024,
    );
    let err = traversal_source
        .find(&candidate("Trap", "Mallory", None))
        .await
        .expect_err("path traversal track ID must be rejected");
    assert!(matches!(err, SourceError::InvalidId(_)));
}

#[tokio::test]
async fn identity_returns_existing_spotify_url_without_network() {
    let (base_url, requests) =
        spawn_mock_server(|_| MockResponse::json(500, "Unexpected", "{}")).await;
    let track = ResolvedAudio {
        path: PathBuf::from("/tmp/song.mp3"),
        title: "Song".to_owned(),
        artist: "Artist".to_owned(),
        source_kind: "local".to_owned(),
        source_ref: "/tmp/song.mp3".to_owned(),
        isrc: None,
        spotify_url: Some("https://open.spotify.com/track/4uLU6hMCjMI75M1A2tKUQC".to_owned()),
        cover_url: None,
        external_url: None,
    };

    let client = reqwest::Client::new();
    let endpoints = IdentityEndpoints {
        musicbrainz_base_url: &base_url,
        odesli_base_url: &base_url,
        acoustid_base_url: &base_url,
        fpcalc_bin: "/nonexistent/fpcalc",
    };

    let resolved = resolve_spotify_url_with_endpoints(&client, &endpoints, &track, None)
        .await
        .expect("resolve should succeed");
    assert_eq!(
        resolved.as_deref(),
        Some("https://open.spotify.com/track/4uLU6hMCjMI75M1A2tKUQC")
    );
    assert!(requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn identity_odesli_200_and_404_return_gracefully() {
    let (odesli_ok_url, _) = spawn_mock_server(|req| {
        if req.path.starts_with("/v1-alpha.1/links") {
            MockResponse::json(
                200,
                "OK",
                serde_json::json!({
                    "linksByPlatform": {
                        "spotify": { "url": "https://open.spotify.com/track/abc123XYZ" }
                    }
                })
                .to_string(),
            )
        } else {
            MockResponse::json(404, "Not Found", "{}")
        }
    })
    .await;

    let (odesli_404_url, _) =
        spawn_mock_server(|_| MockResponse::json(404, "Not Found", "{}")).await;

    let track = ResolvedAudio {
        path: PathBuf::from("/tmp/song.mp3"),
        title: "Unknown".to_owned(),
        artist: "Artist".to_owned(),
        source_kind: "audius".to_owned(),
        source_ref: "Track_01".to_owned(),
        isrc: None,
        spotify_url: None,
        cover_url: None,
        external_url: Some("https://audius.co/artist/song".to_owned()),
    };

    let client = reqwest::Client::new();
    let ok_endpoints = IdentityEndpoints {
        musicbrainz_base_url: &odesli_404_url,
        odesli_base_url: &odesli_ok_url,
        acoustid_base_url: &odesli_404_url,
        fpcalc_bin: "/nonexistent/fpcalc",
    };
    let resolved = resolve_spotify_url_with_endpoints(&client, &ok_endpoints, &track, None)
        .await
        .expect("odesli 200 should resolve");
    assert_eq!(
        resolved.as_deref(),
        Some("https://open.spotify.com/track/abc123XYZ")
    );

    let miss_endpoints = IdentityEndpoints {
        musicbrainz_base_url: &odesli_404_url,
        odesli_base_url: &odesli_404_url,
        acoustid_base_url: &odesli_404_url,
        fpcalc_bin: "/nonexistent/fpcalc",
    };
    let missing = resolve_spotify_url_with_endpoints(&client, &miss_endpoints, &track, None)
        .await
        .expect("odesli 404 must return Ok(None)");
    assert_eq!(missing, None);
}

#[tokio::test]
async fn identity_resolves_via_musicbrainz_isrc_and_odesli() {
    let mbid = "11111111-2222-3333-4444-555555555555";
    let (mock_url, requests) = spawn_mock_server(move |req| {
        if req.path.starts_with("/ws/2/recording?") && req.path.contains("USRC17607839") {
            MockResponse::json(
                200,
                "OK",
                serde_json::json!({
                    "recordings": [{ "id": mbid, "title": "Heroes" }]
                })
                .to_string(),
            )
        } else if req.path.starts_with(&format!("/ws/2/recording/{mbid}")) {
            MockResponse::json(
                200,
                "OK",
                serde_json::json!({
                    "id": mbid,
                    "relations": [{
                        "type": "streaming",
                        "url": { "resource": "https://www.deezer.com/track/99999" }
                    }]
                })
                .to_string(),
            )
        } else if req.path.starts_with("/v1-alpha.1/links") && req.path.contains("deezer") {
            MockResponse::json(
                200,
                "OK",
                serde_json::json!({
                    "linksByPlatform": {
                        "spotify": { "url": "https://open.spotify.com/track/mbResolved99" }
                    }
                })
                .to_string(),
            )
        } else {
            MockResponse::json(404, "Not Found", "{}")
        }
    })
    .await;

    let track = ResolvedAudio {
        path: PathBuf::from("/tmp/heroes.mp3"),
        title: "Heroes".to_owned(),
        artist: "David Bowie".to_owned(),
        source_kind: "local".to_owned(),
        source_ref: "/tmp/heroes.mp3".to_owned(),
        isrc: Some("USRC17607839".to_owned()),
        spotify_url: None,
        cover_url: None,
        external_url: None,
    };

    let client = reqwest::Client::new();
    let endpoints = IdentityEndpoints {
        musicbrainz_base_url: &mock_url,
        odesli_base_url: &mock_url,
        acoustid_base_url: &mock_url,
        fpcalc_bin: "/nonexistent/fpcalc",
    };

    let resolved = resolve_spotify_url_with_endpoints(&client, &endpoints, &track, None)
        .await
        .expect("musicbrainz resolution should succeed");
    assert_eq!(
        resolved.as_deref(),
        Some("https://open.spotify.com/track/mbResolved99")
    );

    let recorded = requests.lock().unwrap();
    let mb_reqs: Vec<_> = recorded
        .iter()
        .filter(|r| r.path.starts_with("/ws/2/recording"))
        .collect();
    assert_eq!(mb_reqs.len(), 2);
    for req in mb_reqs {
        assert!(
            req.user_agent
                .as_deref()
                .is_some_and(|ua| !ua.trim().is_empty()),
            "MusicBrainz requests must send User-Agent header"
        );
    }
}

#[tokio::test]
async fn identity_acoustid_fpcalc_fallback_and_graceful_errors() {
    let dir = TempDir::new("fpcalc");
    let fake_fpcalc = dir.path().join("fpcalc");
    let failing_fpcalc = dir.path().join("fpcalc-fail");

    fs::write(
        &fake_fpcalc,
        "#!/bin/sh\nprintf '{\"duration\": 180.6, \"fingerprint\": \"AQADTEST\"}\\n'\n",
    )
    .unwrap();
    fs::write(&failing_fpcalc, "#!/bin/sh\necho bad >&2\nexit 1\n").unwrap();

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&fake_fpcalc, fs::Permissions::from_mode(0o755)).unwrap();
        fs::set_permissions(&failing_fpcalc, fs::Permissions::from_mode(0o755)).unwrap();
    }

    let mbid = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
    let (mock_url, requests) = spawn_mock_server(move |req| {
        if req.path.starts_with("/v2/lookup") {
            MockResponse::json(
                200,
                "OK",
                serde_json::json!({
                    "status": "ok",
                    "results": [{
                        "score": 0.94,
                        "recordings": [{
                            "id": mbid,
                            "isrcs": ["GBAYE0000123"]
                        }]
                    }]
                })
                .to_string(),
            )
        } else if req.path.starts_with("/ws/2/recording?") && req.path.contains("GBAYE0000123") {
            MockResponse::json(
                200,
                "OK",
                serde_json::json!({
                    "recordings": [{ "id": mbid }]
                })
                .to_string(),
            )
        } else if req.path.starts_with(&format!("/ws/2/recording/{mbid}")) {
            MockResponse::json(
                200,
                "OK",
                serde_json::json!({
                    "id": mbid,
                    "relations": [{
                        "type": "streaming",
                        "url": { "resource": "https://open.spotify.com/track/fpResolved77" }
                    }]
                })
                .to_string(),
            )
        } else if req.path.starts_with("/ws/2/recording?") {
            MockResponse::json(200, "OK", r#"{"recordings":[]}"#)
        } else {
            MockResponse::json(404, "Not Found", "{}")
        }
    })
    .await;

    let track = ResolvedAudio {
        path: dir.path().join("mystery.mp3"),
        title: "Unknown Track".to_owned(),
        artist: "Unknown Artist".to_owned(),
        source_kind: "local".to_owned(),
        source_ref: "mystery.mp3".to_owned(),
        isrc: None,
        spotify_url: None,
        cover_url: None,
        external_url: None,
    };

    let client = reqwest::Client::new();
    let ok_endpoints = IdentityEndpoints {
        musicbrainz_base_url: &mock_url,
        odesli_base_url: &mock_url,
        acoustid_base_url: &mock_url,
        fpcalc_bin: fake_fpcalc.to_str().unwrap(),
    };

    let resolved =
        resolve_spotify_url_with_endpoints(&client, &ok_endpoints, &track, Some("secret-key"))
            .await
            .expect("acoustid fallback should succeed");
    assert_eq!(
        resolved.as_deref(),
        Some("https://open.spotify.com/track/fpResolved77")
    );
    assert!(requests.lock().unwrap().iter().any(|r| {
        r.path.starts_with("/v2/lookup")
            && r.path.contains("duration=181")
            && r.path.contains("meta=recordings+isrcs")
            && !r.path.contains("%2B")
    }));

    let missing_bin_endpoints = IdentityEndpoints {
        musicbrainz_base_url: &mock_url,
        odesli_base_url: &mock_url,
        acoustid_base_url: &mock_url,
        fpcalc_bin: "/nonexistent/fpcalc",
    };
    assert_eq!(
        resolve_spotify_url_with_endpoints(
            &client,
            &missing_bin_endpoints,
            &track,
            Some("secret-key"),
        )
        .await
        .expect("missing fpcalc should degrade to Ok(None)"),
        None
    );

    let fail_bin_endpoints = IdentityEndpoints {
        musicbrainz_base_url: &mock_url,
        odesli_base_url: &mock_url,
        acoustid_base_url: &mock_url,
        fpcalc_bin: failing_fpcalc.to_str().unwrap(),
    };
    assert_eq!(
        resolve_spotify_url_with_endpoints(
            &client,
            &fail_bin_endpoints,
            &track,
            Some("secret-key"),
        )
        .await
        .expect("failing fpcalc should degrade to Ok(None)"),
        None
    );

    let (no_key_url, no_key_reqs) =
        spawn_mock_server(|_| MockResponse::json(200, "OK", r#"{"recordings":[]}"#)).await;
    let no_key_endpoints = IdentityEndpoints {
        musicbrainz_base_url: &no_key_url,
        odesli_base_url: &no_key_url,
        acoustid_base_url: &no_key_url,
        fpcalc_bin: fake_fpcalc.to_str().unwrap(),
    };
    assert_eq!(
        resolve_spotify_url_with_endpoints(&client, &no_key_endpoints, &track, None)
            .await
            .expect("missing acoustid key should return Ok(None)"),
        None
    );
    assert!(
        !no_key_reqs
            .lock()
            .unwrap()
            .iter()
            .any(|r| r.path.starts_with("/v2/lookup")),
        "AcoustID must not be called without a key"
    );

    let (acoustid_500_url, _) =
        spawn_mock_server(|_| MockResponse::json(500, "Error", "{}")).await;
    let bad_acoustid_endpoints = IdentityEndpoints {
        musicbrainz_base_url: &acoustid_500_url,
        odesli_base_url: &acoustid_500_url,
        acoustid_base_url: &acoustid_500_url,
        fpcalc_bin: fake_fpcalc.to_str().unwrap(),
    };
    assert_eq!(
        resolve_spotify_url_with_endpoints(
            &client,
            &bad_acoustid_endpoints,
            &track,
            Some("secret-key"),
        )
        .await
        .expect("acoustid 500 should degrade to Ok(None)"),
        None
    );
}

#[tokio::test]
async fn audius_source_rejects_oversized_streams_and_disables_cache_at_zero_max_bytes() {
    let cache_dir = TempDir::new("audius-caps");
    let client = reqwest::Client::new();

    // Case 1: oversized Content-Length
    let (cl_url, _) = spawn_mock_server(|req| {
        if req.path.starts_with("/v1/tracks/search") {
            MockResponse::json(
                200,
                "OK",
                serde_json::json!({
                    "data": [{
                        "id": "BigCL",
                        "title": "Huge",
                        "user": { "name": "Artist", "handle": "artist" },
                        "is_streamable": true
                    }]
                })
                .to_string(),
            )
        } else {
            MockResponse::bytes(200, "OK", "audio/mpeg", vec![9u8; 500])
        }
    })
    .await;
    let cl_source = AudiusSource::with_client_and_base_url(
        client.clone(),
        &cl_url,
        cache_dir.path().to_path_buf(),
        200,
    );
    assert_eq!(
        cl_source
            .find(&candidate("Huge", "Artist", None))
            .await
            .expect("oversized Content-Length should degrade cleanly"),
        None
    );
    assert!(fs::read_dir(cache_dir.path()).unwrap().next().is_none());

    // Case 2: chunked response with no Content-Length exceeding max_bytes
    let (chunked_url, _) = spawn_mock_server(|req| {
        if req.path.starts_with("/v1/tracks/search") {
            MockResponse::json(
                200,
                "OK",
                serde_json::json!({
                    "data": [{
                        "id": "BigChunked",
                        "title": "HugeChunked",
                        "user": { "name": "Artist", "handle": "artist" },
                        "is_streamable": true
                    }]
                })
                .to_string(),
            )
        } else {
            MockResponse {
                status: 200,
                reason: "OK",
                headers: vec![
                    ("Content-Type", "audio/mpeg".to_owned()),
                    ("Transfer-Encoding", "chunked".to_owned()),
                ],
                body: vec![8u8; 500],
            }
        }
    })
    .await;
    let chunked_source = AudiusSource::with_client_and_base_url(
        client.clone(),
        &chunked_url,
        cache_dir.path().to_path_buf(),
        200,
    );
    assert_eq!(
        chunked_source
            .find(&candidate("HugeChunked", "Artist", None))
            .await
            .expect("oversized chunked stream should degrade cleanly"),
        None
    );
    assert!(fs::read_dir(cache_dir.path()).unwrap().next().is_none());

    // Case 3: max_bytes == 0 disables caching/downloads without hitting network
    let (zero_url, zero_reqs) =
        spawn_mock_server(|_| MockResponse::json(500, "Unexpected", "{}")).await;
    let zero_source = AudiusSource::with_client_and_base_url(
        client,
        &zero_url,
        cache_dir.path().to_path_buf(),
        0,
    );
    assert_eq!(
        zero_source
            .find(&candidate("Anything", "Artist", None))
            .await
            .expect("max_bytes=0 should return Ok(None)"),
        None
    );
    assert!(zero_reqs.lock().unwrap().is_empty());
}

#[tokio::test]
async fn identity_filters_non_music_relations_dedups_and_caps_fanout() {
    let mbid1 = "11111111-1111-1111-1111-111111111111";
    let mbid2 = "22222222-2222-2222-2222-222222222222";
    let mbid3 = "33333333-3333-3333-3333-333333333333";
    let mbid4 = "44444444-4444-4444-4444-444444444444";
    let mbid5 = "55555555-5555-5555-5555-555555555555";

    let (mock_url, requests) = spawn_mock_server(move |req| {
        if req.path.starts_with("/ws/2/recording?") {
            MockResponse::json(
                200,
                "OK",
                serde_json::json!({
                    "recordings": [
                        { "id": mbid1 },
                        { "id": mbid2 },
                        { "id": mbid3 },
                        { "id": mbid4 },
                        { "id": mbid5 }
                    ]
                })
                .to_string(),
            )
        } else if req.path.starts_with(&format!("/ws/2/recording/{mbid1}")) {
            MockResponse::json(
                200,
                "OK",
                serde_json::json!({
                    "id": mbid1,
                    "relations": [
                        { "url": { "resource": "https://en.wikipedia.org/wiki/Song" } },
                        { "url": { "resource": "https://evil-deezer.com/track/1" } },
                        { "url": { "resource": "https://www.deezer.com/track/1" } },
                        { "url": { "resource": "https://www.deezer.com/track/1" } },
                        { "url": { "resource": "https://music.apple.com/us/album/2" } },
                        { "url": { "resource": "https://tidal.com/browse/track/3" } }
                    ]
                })
                .to_string(),
            )
        } else if req.path.starts_with(&format!("/ws/2/recording/{mbid2}")) {
            MockResponse::json(
                200,
                "OK",
                serde_json::json!({
                    "id": mbid2,
                    "relations": [
                        { "url": { "resource": "https://soundcloud.com/a/4" } },
                        { "url": { "resource": "https://artist.bandcamp.com/track/5" } },
                        { "url": { "resource": "https://www.youtube.com/watch?v=6" } },
                        { "url": { "resource": "https://audius.co/a/7" } }
                    ]
                })
                .to_string(),
            )
        } else if req.path.starts_with("/ws/2/recording/") {
            MockResponse::json(
                200,
                "OK",
                serde_json::json!({
                    "relations": [
                        { "url": { "resource": "https://youtu.be/8" } }
                    ]
                })
                .to_string(),
            )
        } else {
            MockResponse::json(404, "Not Found", "{}")
        }
    })
    .await;

    let track = ResolvedAudio {
        path: PathBuf::from("/tmp/fanout.mp3"),
        title: "Fanout".to_owned(),
        artist: "Artist".to_owned(),
        source_kind: "local".to_owned(),
        source_ref: "/tmp/fanout.mp3".to_owned(),
        isrc: None,
        spotify_url: None,
        cover_url: None,
        external_url: None,
    };

    let client = reqwest::Client::new();
    let endpoints = IdentityEndpoints {
        musicbrainz_base_url: &mock_url,
        odesli_base_url: &mock_url,
        acoustid_base_url: &mock_url,
        fpcalc_bin: "/nonexistent/fpcalc",
    };

    let resolved = resolve_spotify_url_with_endpoints(&client, &endpoints, &track, None)
        .await
        .expect("bounded fan-out should return Ok(None)");
    assert_eq!(resolved, None);

    let recorded = requests.lock().unwrap();
    let mb_detail_calls = recorded
        .iter()
        .filter(|r| r.path.starts_with("/ws/2/recording/"))
        .count();
    let odesli_calls: Vec<_> = recorded
        .iter()
        .filter(|r| r.path.starts_with("/v1-alpha.1/links"))
        .collect();

    assert_eq!(mb_detail_calls, 3, "MusicBrainz detail calls must be capped at 3");
    assert_eq!(odesli_calls.len(), 5, "Odesli calls must be capped at 5");
    assert!(
        odesli_calls
            .iter()
            .all(|r| !r.path.contains("wikipedia") && !r.path.contains("evil-deezer")),
        "non-music and spoofed hosts must be skipped"
    );
    assert_eq!(
        odesli_calls
            .iter()
            .filter(|r| r.path.contains("deezer.com%2Ftrack%2F1"))
            .count(),
        1,
        "duplicate music relation URLs must be deduplicated"
    );
}
