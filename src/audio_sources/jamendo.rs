use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use reqwest::Client;
use serde::Deserialize;
use tracing::{debug, warn};

use crate::radio_brain::CandidateTrack;

use super::audius::{
    evict_cache_lru_except, sanitize_track_id, stream_to_part_file, touch_mtime, PartFileGuard,
};
use super::catalog::SeedTrack;
use super::{normalize_text, AudioSource, ResolvedAudio, SourceError};

const DEFAULT_JAMENDO_BASE_URL: &str = "https://api.jamendo.com";
const REQUEST_TIMEOUT_SECS: u64 = 15;
const DEFAULT_MAX_DOWNLOAD_BYTES: u64 = 64 * 1024 * 1024;
const MIN_SEED_DURATION_SECS: u64 = 30;
const MAX_SEED_DURATION_SECS: u64 = 15 * 60;

static TEMP_FILE_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone)]
pub struct JamendoSource {
    client: Client,
    base_url: String,
    client_id: String,
    cache_dir: PathBuf,
    max_bytes: u64,
}

#[derive(Debug, Deserialize)]
struct JamendoTracksResponse {
    #[serde(default)]
    results: Vec<JamendoTrack>,
}

#[derive(Debug, Deserialize)]
struct JamendoTrack {
    id: String,
    name: String,
    artist_name: String,
    album_name: Option<String>,
    duration: Option<u64>,
    image: Option<String>,
    audio: Option<String>,
    audiodownload: Option<String>,
    #[serde(default)]
    audiodownload_allowed: bool,
    shareurl: Option<String>,
}

impl JamendoSource {
    pub fn new(client_id: String, cache_dir: PathBuf, max_bytes: u64) -> Self {
        let client = Client::builder()
            .timeout(Duration::from_secs(REQUEST_TIMEOUT_SECS))
            .build()
            .unwrap_or_else(|err| {
                warn!(error = %err, "failed to build custom Jamendo HTTP client; using default");
                Client::new()
            });

        Self {
            client,
            base_url: DEFAULT_JAMENDO_BASE_URL.to_owned(),
            client_id,
            cache_dir,
            max_bytes,
        }
    }

    pub fn with_client_and_base_url(
        client: Client,
        base_url: impl Into<String>,
        client_id: impl Into<String>,
        cache_dir: PathBuf,
        max_bytes: u64,
    ) -> Self {
        Self {
            client,
            base_url: base_url.into().trim_end_matches('/').to_owned(),
            client_id: client_id.into(),
            cache_dir,
            max_bytes,
        }
    }

    /// Fetches popular Creative Commons Jamendo tracks (filtered to 30s..=15m).
    pub async fn fetch_popular_tracks(&self, tag: Option<&str>, limit: usize) -> Vec<SeedTrack> {
        let url = format!("{}/v3.0/tracks/", self.base_url);
        let limit_str = limit.to_string();
        let mut req = self.client.get(&url).query(&[
            ("client_id", self.client_id.as_str()),
            ("format", "json"),
            ("order", "popularity_week"),
            ("limit", limit_str.as_str()),
            ("audioformat", "flac"),
            ("imagesize", "500"),
            ("audiodownload_allowed", "true"),
        ]);
        if let Some(t) = tag.map(str::trim).filter(|t| !t.is_empty()) {
            req = req.query(&[("tags", t)]);
        }

        let response = match req.send().await {
            Ok(resp) => resp,
            Err(err) => {
                warn!(error = %err, tag = ?tag, "Jamendo popular tracks request failed");
                return Vec::new();
            }
        };

        if !response.status().is_success() {
            warn!(status = %response.status(), tag = ?tag, "Jamendo popular request returned non-success");
            return Vec::new();
        }

        let payload: JamendoTracksResponse = match response.json().await {
            Ok(payload) => payload,
            Err(err) => {
                warn!(error = %err, tag = ?tag, "failed to decode Jamendo popular response");
                return Vec::new();
            }
        };

        payload
            .results
            .into_iter()
            .filter(|track| track.audiodownload_allowed)
            .filter(|track| {
                track
                    .duration
                    .is_none_or(|d| (MIN_SEED_DURATION_SECS..=MAX_SEED_DURATION_SECS).contains(&d))
            })
            .filter_map(|track| {
                let safe_id = sanitize_track_id(&track.id).ok()?;
                let title = track.name.trim().to_owned();
                let artist = track.artist_name.trim().to_owned();
                if title.is_empty() || artist.is_empty() {
                    return None;
                }
                let album = track
                    .album_name
                    .map(|a| a.trim().to_owned())
                    .filter(|a| !a.is_empty());
                let cover_url = track
                    .image
                    .map(|u| u.trim().to_owned())
                    .filter(|u| !u.is_empty());
                Some(SeedTrack {
                    track_key: format!("jamendo:{safe_id}"),
                    title,
                    artist,
                    album,
                    duration_ms: track.duration.map(|d| (d as i64).saturating_mul(1000)),
                    isrc: None,
                    cover_url,
                    source_kind: "jamendo".to_owned(),
                    source_ref: safe_id,
                })
            })
            .take(limit)
            .collect()
    }

    async fn fetch_track_metadata(&self, safe_id: &str, audioformat: &str) -> Option<JamendoTrack> {
        let url = format!("{}/v3.0/tracks/", self.base_url);
        let response = self
            .client
            .get(&url)
            .query(&[
                ("client_id", self.client_id.as_str()),
                ("format", "json"),
                ("id", safe_id),
                ("audioformat", audioformat),
                ("imagesize", "500"),
            ])
            .send()
            .await
            .ok()?;

        if !response.status().is_success() {
            return None;
        }
        let payload: JamendoTracksResponse = response.json().await.ok()?;
        payload.results.into_iter().next()
    }

    async fn cached_path_if_present(&self, safe_id: &str) -> Option<PathBuf> {
        for ext in ["flac", "mp3"] {
            let path = self.cache_dir.join(format!("jamendo-{safe_id}.{ext}"));
            if let Ok(meta) = tokio::fs::metadata(&path).await {
                if meta.is_file() && meta.len() > 0 {
                    touch_mtime(&path);
                    return Some(path);
                }
            }
        }
        None
    }

    async fn download_track_audio(
        &self,
        safe_id: &str,
        track: &JamendoTrack,
    ) -> Result<Option<PathBuf>, SourceError> {
        // Prefer FLAC download when allowed, then audio stream URL, and fall back to mp32 VBR.
        let mut urls: Vec<(String, &'static str)> = Vec::new();
        if track.audiodownload_allowed {
            if let Some(dl) = track.audiodownload.as_deref().filter(|s| !s.trim().is_empty()) {
                urls.push((dl.trim().to_owned(), ext_from_url(dl)));
            }
        }
        if let Some(audio) = track.audio.as_deref().filter(|s| !s.trim().is_empty()) {
            let trimmed = audio.trim().to_owned();
            if !urls.iter().any(|(existing, _)| existing == &trimmed) {
                urls.push((trimmed, ext_from_url(audio)));
            }
        }

        // If FLAC wasn't returned, explicitly try mp32 VBR.
        if urls.is_empty() {
            if let Some(mp3_track) = self.fetch_track_metadata(safe_id, "mp32").await {
                if mp3_track.audiodownload_allowed {
                    if let Some(dl) = mp3_track
                        .audiodownload
                        .as_deref()
                        .filter(|s| !s.trim().is_empty())
                    {
                        urls.push((dl.trim().to_owned(), "mp3"));
                    }
                }
                if let Some(audio) = mp3_track.audio.as_deref().filter(|s| !s.trim().is_empty()) {
                    urls.push((audio.trim().to_owned(), "mp3"));
                }
            }
        }

        for (url, default_ext) in urls {
            let mut resp = match self.client.get(&url).send().await {
                Ok(resp) => resp,
                Err(err) => {
                    warn!(track_id = %safe_id, error = %err, "Jamendo audio request failed");
                    continue;
                }
            };
            if !resp.status().is_success() {
                warn!(
                    track_id = %safe_id,
                    status = %resp.status(),
                    "Jamendo audio returned non-success status"
                );
                continue;
            }

            let ext = ext_from_response(&resp, default_ext);
            let cache_path = self.cache_dir.join(format!("jamendo-{safe_id}.{ext}"));
            tokio::fs::create_dir_all(&self.cache_dir).await?;
            let part_path = temp_part_path(&self.cache_dir, safe_id);
            let mut part_guard = PartFileGuard::new(part_path.clone());
            let max_file_bytes = self.max_bytes.min(DEFAULT_MAX_DOWNLOAD_BYTES);

            match stream_to_part_file(&mut resp, &part_path, max_file_bytes).await {
                Ok(bytes) if bytes > 0 => {}
                Ok(_) => {
                    warn!(track_id = %safe_id, "Jamendo stream returned empty body");
                    continue;
                }
                Err(err) => {
                    warn!(track_id = %safe_id, error = %err, "failed while streaming Jamendo audio");
                    continue;
                }
            }

            tokio::fs::rename(&part_path, &cache_path).await?;
            part_guard.disarm();

            let cache_dir = self.cache_dir.clone();
            let max_bytes = self.max_bytes;
            let protected = cache_path.clone();
            if let Err(err) = tokio::task::spawn_blocking(move || {
                evict_cache_lru_except(&cache_dir, max_bytes, Some(&protected))
            })
            .await
            .map_err(std::io::Error::other)?
            {
                warn!(error = %err, "failed to evict Jamendo cache");
            }

            return Ok(Some(cache_path));
        }

        Ok(None)
    }
}

#[async_trait]
impl AudioSource for JamendoSource {
    /// Resolves a Jamendo Creative Commons track (preferring FLAC, falling back to high-quality
    /// MP3 VBR) and caches it inside the shared LRU-bounded cache directory.
    async fn find(&self, candidate: &CandidateTrack) -> Result<Option<ResolvedAudio>, SourceError> {
        if self.max_bytes == 0 || self.client_id.trim().is_empty() {
            debug!("Jamendo source disabled (max_bytes == 0 or empty client_id)");
            return Ok(None);
        }

        let direct_id = if candidate.source_kind.as_deref() == Some("jamendo") {
            candidate.source_ref.as_deref()
        } else {
            candidate.track_key.strip_prefix("jamendo:")
        };

        if let Some(raw_id) = direct_id {
            let safe_id = sanitize_track_id(raw_id)?;
            if let Some(cache_path) = self.cached_path_if_present(&safe_id).await {
                return Ok(Some(ResolvedAudio {
                    path: cache_path,
                    title: candidate.title.clone(),
                    artist: candidate.artist.clone(),
                    source_kind: "jamendo".to_owned(),
                    source_ref: safe_id.clone(),
                    isrc: candidate.isrc.clone(),
                    spotify_url: candidate.spotify_url.clone(),
                    cover_url: candidate.cover_url.clone(),
                    external_url: Some(format!("https://www.jamendo.com/track/{safe_id}")),
                }));
            }

            let Some(track) = self.fetch_track_metadata(&safe_id, "flac").await else {
                return Ok(None);
            };
            let Some(cache_path) = self.download_track_audio(&safe_id, &track).await? else {
                return Ok(None);
            };
            return Ok(Some(build_resolved_audio(cache_path, safe_id, track, candidate)));
        }

        let query = format!("{} {}", candidate.artist.trim(), candidate.title.trim());
        let search_url = format!("{}/v3.0/tracks/", self.base_url);
        let response = match self
            .client
            .get(&search_url)
            .query(&[
                ("client_id", self.client_id.as_str()),
                ("format", "json"),
                ("search", query.as_str()),
                ("limit", "10"),
                ("audioformat", "flac"),
                ("imagesize", "500"),
                ("audiodownload_allowed", "true"),
            ])
            .send()
            .await
        {
            Ok(resp) => resp,
            Err(err) => {
                warn!(error = %err, "Jamendo search request failed");
                return Ok(None);
            }
        };

        if !response.status().is_success() {
            warn!(status = %response.status(), "Jamendo search returned non-success status");
            return Ok(None);
        }

        let payload: JamendoTracksResponse = match response.json().await {
            Ok(payload) => payload,
            Err(err) => {
                warn!(error = %err, "failed to decode Jamendo search response");
                return Ok(None);
            }
        };

        let Some(hit) = select_matching_track(payload.results, candidate) else {
            return Ok(None);
        };
        let safe_id = sanitize_track_id(&hit.id)?;

        if let Some(cache_path) = self.cached_path_if_present(&safe_id).await {
            return Ok(Some(build_resolved_audio(cache_path, safe_id, hit, candidate)));
        }
        let Some(cache_path) = self.download_track_audio(&safe_id, &hit).await? else {
            return Ok(None);
        };

        Ok(Some(build_resolved_audio(cache_path, safe_id, hit, candidate)))
    }
}

fn select_matching_track(tracks: Vec<JamendoTrack>, candidate: &CandidateTrack) -> Option<JamendoTrack> {
    let target_title = normalize_text(&candidate.title);
    let target_artist = normalize_text(&candidate.artist);
    if target_title.is_empty() || target_artist.is_empty() {
        return None;
    }

    tracks.into_iter().find(|track| {
        track.audiodownload_allowed
            && normalize_text(&track.name) == target_title
            && normalize_text(&track.artist_name) == target_artist
    })
}

fn build_resolved_audio(
    path: PathBuf,
    safe_id: String,
    hit: JamendoTrack,
    candidate: &CandidateTrack,
) -> ResolvedAudio {
    let cover_url = hit
        .image
        .filter(|s| !s.trim().is_empty())
        .or_else(|| candidate.cover_url.clone());
    let external_url = hit
        .shareurl
        .filter(|s| !s.trim().is_empty())
        .or_else(|| Some(format!("https://www.jamendo.com/track/{safe_id}")));

    ResolvedAudio {
        path,
        title: hit.name,
        artist: hit.artist_name,
        source_kind: "jamendo".to_owned(),
        source_ref: safe_id,
        isrc: candidate.isrc.clone(),
        spotify_url: candidate.spotify_url.clone(),
        cover_url,
        external_url,
    }
}

fn ext_from_url(url: &str) -> &'static str {
    let lower = url.to_ascii_lowercase();
    if lower.contains("format=flac") || lower.contains(".flac") {
        "flac"
    } else {
        "mp3"
    }
}

fn ext_from_response(resp: &reqwest::Response, fallback: &'static str) -> &'static str {
    let ct = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();
    if ct.contains("flac") {
        "flac"
    } else if ct.contains("mpeg") || ct.contains("mp3") {
        "mp3"
    } else {
        fallback
    }
}

fn temp_part_path(cache_dir: &Path, safe_id: &str) -> PathBuf {
    let nonce = TEMP_FILE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    cache_dir.join(format!(
        "jamendo-{safe_id}.{}-{nanos}-{nonce}.part",
        std::process::id()
    ))
}
