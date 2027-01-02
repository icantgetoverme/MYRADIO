use std::fs::{self, OpenOptions};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use reqwest::Client;
use serde::Deserialize;
use tokio::io::AsyncWriteExt;
use tracing::{debug, warn};

use crate::radio_brain::CandidateTrack;

use super::catalog::SeedTrack;
use super::{normalize_isrc, normalize_text, AudioSource, ResolvedAudio, SourceError};

const DEFAULT_AUDIUS_BASE_URL: &str = "https://api.audius.co";
const DEFAULT_APP_NAME: &str = "spotify_radio";
const REQUEST_TIMEOUT_SECS: u64 = 15;
const MAX_TRACK_ID_LEN: usize = 128;
const DEFAULT_MAX_DOWNLOAD_BYTES: u64 = 64 * 1024 * 1024;
const STALE_PART_MAX_AGE: Duration = Duration::from_secs(10 * 60);
const MIN_SEED_PLAYS: u64 = 250;
const MIN_SEED_FAVORITES: u64 = 10;
const MIN_SEED_REPOSTS: u64 = 5;
const MAX_SEED_DURATION_SECS: u64 = 15 * 60;

static TEMP_FILE_COUNTER: AtomicU64 = AtomicU64::new(0);

pub(crate) struct PartFileGuard {
    path: Option<PathBuf>,
}

impl PartFileGuard {
    pub(crate) fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    pub(crate) fn disarm(&mut self) {
        self.path = None;
    }
}

impl Drop for PartFileGuard {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            let _ = fs::remove_file(path);
        }
    }
}

#[derive(Debug, Clone)]
pub struct AudiusSource {
    client: Client,
    base_url: String,
    app_name: String,
    cache_dir: PathBuf,
    max_bytes: u64,
}

#[derive(Debug, Deserialize)]
struct AudiusSearchResponse {
    #[serde(default)]
    data: Vec<AudiusTrack>,
}

#[derive(Debug, Deserialize)]
struct AudiusTrack {
    id: String,
    title: String,
    user: AudiusUser,
    permalink: Option<String>,
    artwork: Option<AudiusArtwork>,
    isrc: Option<String>,
    duration: Option<u64>,
    play_count: Option<u64>,
    favorite_count: Option<u64>,
    repost_count: Option<u64>,
    is_available: Option<bool>,
    is_unlisted: Option<bool>,
    is_delete: Option<bool>,
    #[serde(default = "default_streamable")]
    is_streamable: bool,
}

#[derive(Debug, Deserialize)]
struct AudiusUser {
    name: String,
    handle: Option<String>,
    is_verified: Option<bool>,
}

#[derive(Debug, Deserialize)]
struct AudiusArtwork {
    #[serde(rename = "480x480")]
    medium: Option<String>,
    #[serde(rename = "1000x1000")]
    large: Option<String>,
    #[serde(rename = "150x150")]
    small: Option<String>,
}

fn default_streamable() -> bool {
    true
}

impl AudiusSource {
    pub fn new(cache_dir: PathBuf, max_bytes: u64) -> Self {
        let client = Client::builder()
            .timeout(Duration::from_secs(REQUEST_TIMEOUT_SECS))
            .build()
            .unwrap_or_else(|err| {
                warn!(error = %err, "failed to build custom Audius HTTP client; using default");
                Client::new()
            });

        Self {
            client,
            base_url: DEFAULT_AUDIUS_BASE_URL.to_owned(),
            app_name: DEFAULT_APP_NAME.to_owned(),
            cache_dir,
            max_bytes,
        }
    }

    pub fn with_client_and_base_url(
        client: Client,
        base_url: impl Into<String>,
        cache_dir: PathBuf,
        max_bytes: u64,
    ) -> Self {
        Self {
            client,
            base_url: base_url.into().trim_end_matches('/').to_owned(),
            app_name: DEFAULT_APP_NAME.to_owned(),
            cache_dir,
            max_bytes,
        }
    }
    /// Fetches monthly trending streamable Audius tracks, filtering unavailable/unlisted/deleted
    /// entries, tracks outside 45s..=15m, and low-engagement uploads (when metrics are present),
    /// then sorting by engagement score before taking `limit`.
    pub async fn fetch_trending_tracks(&self, genre: Option<&str>, limit: usize) -> Vec<SeedTrack> {
        let url = format!("{}/v1/tracks/trending", self.base_url);
        let mut req = self
            .client
            .get(&url)
            .query(&[("time", "month"), ("app_name", self.app_name.as_str())]);
        if let Some(g) = genre.map(str::trim).filter(|g| !g.is_empty()) {
            req = req.query(&[("genre", g)]);
        }

        let response = match req.send().await {
            Ok(resp) => resp,
            Err(err) => {
                warn!(error = %err, genre = ?genre, "Audius trending request failed");
                return Vec::new();
            }
        };

        if !response.status().is_success() {
            warn!(
                status = %response.status(),
                genre = ?genre,
                "Audius trending returned non-success status"
            );
            return Vec::new();
        }

        let payload: AudiusSearchResponse = match response.json().await {
            Ok(payload) => payload,
            Err(err) => {
                warn!(error = %err, genre = ?genre, "failed to decode Audius trending response");
                return Vec::new();
            }
        };

        let mut ranked: Vec<(u64, SeedTrack)> = payload
            .data
            .into_iter()
            .filter(|track| {
                track.is_streamable
                    && track.is_available != Some(false)
                    && track.is_unlisted != Some(true)
                    && track.is_delete != Some(true)
            })
            .filter(|track| {
                track
                    .duration
                    .is_none_or(|d| (45..=MAX_SEED_DURATION_SECS).contains(&d))
            })
            .filter(meets_audius_quality_bar)
            .filter_map(|track| {
                let score = audius_engagement_score(&track);
                let safe_id = sanitize_track_id(&track.id).ok()?;
                let title = track.title.trim().to_owned();
                let artist = track.user.name.trim().to_owned();
                if title.is_empty() || artist.is_empty() {
                    return None;
                }
                let cover_url = track
                    .artwork
                    .and_then(|art| art.medium.or(art.large).or(art.small));
                Some((
                    score,
                    SeedTrack {
                        track_key: format!("audius:{safe_id}"),
                        title,
                        artist,
                        album: None,
                        duration_ms: track.duration.map(|d| (d as i64).saturating_mul(1000)),
                        isrc: track.isrc,
                        cover_url,
                        source_kind: "audius".to_owned(),
                        source_ref: safe_id,
                    },
                ))
            })
            .collect();

        ranked.sort_by(|a, b| {
            b.0.cmp(&a.0)
                .then_with(|| a.1.track_key.cmp(&b.1.track_key))
        });

        ranked
            .into_iter()
            .take(limit)
            .map(|(_, track)| track)
            .collect()
    }

    async fn stream_id_to_cache(&self, safe_id: &str) -> Result<Option<PathBuf>, SourceError> {
        let cache_path = self.cache_dir.join(format!("audius-{safe_id}.mp3"));

        if let Ok(meta) = tokio::fs::metadata(&cache_path).await {
            if meta.is_file() && meta.len() > 0 {
                touch_mtime(&cache_path);
                return Ok(Some(cache_path));
            }
        }

        let stream_url = format!("{}/v1/tracks/{safe_id}/stream", self.base_url);
        let mut stream_resp = match self
            .client
            .get(&stream_url)
            .query(&[("app_name", self.app_name.as_str())])
            .send()
            .await
        {
            Ok(resp) => resp,
            Err(err) => {
                warn!(track_id = %safe_id, error = %err, "Audius stream request failed");
                return Ok(None);
            }
        };

        if !stream_resp.status().is_success() {
            warn!(
                track_id = %safe_id,
                status = %stream_resp.status(),
                "Audius stream returned non-success status"
            );
            return Ok(None);
        }

        tokio::fs::create_dir_all(&self.cache_dir).await?;
        let part_path = temp_part_path(&self.cache_dir, safe_id);
        let mut part_guard = PartFileGuard::new(part_path.clone());
        let max_file_bytes = self.max_bytes.min(DEFAULT_MAX_DOWNLOAD_BYTES);

        let write_result = stream_to_part_file(&mut stream_resp, &part_path, max_file_bytes).await;
        match write_result {
            Ok(bytes_written) if bytes_written > 0 => {}
            Ok(_) => {
                warn!(track_id = %safe_id, "Audius stream returned empty body");
                return Ok(None);
            }
            Err(err) => {
                warn!(track_id = %safe_id, error = %err, "failed while streaming Audius audio");
                return Ok(None);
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
            warn!(error = %err, "failed to evict Audius cache");
        }

        Ok(Some(cache_path))
    }
}

#[async_trait]
impl AudioSource for AudiusSource {
    /// Resolves an Audius track (directly via `source_ref` / `audius:` key, or by search) and
    /// streams it to the LRU-bounded cache.
    ///
    /// Setting `max_bytes == 0` disables caching/downloads and returns `Ok(None)`. Each download
    /// is capped at `max_bytes.min(64 MiB)` and streamed into an RAII-guarded `.part` temp file.
    /// API outages, non-2xx responses, timeouts, oversized streams, and missing matches degrade
    /// cleanly to `Ok(None)` so callers can advance to the next candidate. Invalid track IDs and
    /// local filesystem errors are returned as `Err(SourceError)`.
    async fn find(&self, candidate: &CandidateTrack) -> Result<Option<ResolvedAudio>, SourceError> {
        if self.max_bytes == 0 {
            debug!("Audius cache disabled (max_bytes == 0)");
            return Ok(None);
        }

        let direct_id = if candidate.source_kind.as_deref() == Some("audius") {
            candidate.source_ref.as_deref()
        } else {
            candidate.track_key.strip_prefix("audius:")
        };

        if let Some(raw_id) = direct_id {
            let safe_id = sanitize_track_id(raw_id)?;
            let Some(cache_path) = self.stream_id_to_cache(&safe_id).await? else {
                return Ok(None);
            };
            return Ok(Some(ResolvedAudio {
                path: cache_path,
                title: candidate.title.clone(),
                artist: candidate.artist.clone(),
                source_kind: "audius".to_owned(),
                source_ref: safe_id.clone(),
                isrc: candidate.isrc.clone(),
                spotify_url: candidate.spotify_url.clone(),
                cover_url: candidate.cover_url.clone(),
                external_url: Some(format!("https://audius.co/tracks/{safe_id}")),
            }));
        }

        let query = format!("{} {}", candidate.artist.trim(), candidate.title.trim());
        let search_url = format!("{}/v1/tracks/search", self.base_url);

        let response = match self
            .client
            .get(&search_url)
            .query(&[("query", query.as_str()), ("app_name", self.app_name.as_str())])
            .send()
            .await
        {
            Ok(resp) => resp,
            Err(err) => {
                warn!(error = %err, "Audius search request failed");
                return Ok(None);
            }
        };

        if !response.status().is_success() {
            warn!(status = %response.status(), "Audius search returned non-success status");
            return Ok(None);
        }

        let payload: AudiusSearchResponse = match response.json().await {
            Ok(payload) => payload,
            Err(err) => {
                warn!(error = %err, "failed to decode Audius search response");
                return Ok(None);
            }
        };

        let Some(hit) = select_matching_track(payload.data, candidate) else {
            return Ok(None);
        };

        let safe_id = sanitize_track_id(&hit.id)?;
        let Some(cache_path) = self.stream_id_to_cache(&safe_id).await? else {
            return Ok(None);
        };

        Ok(Some(build_resolved_audio(cache_path, safe_id, hit, candidate)))
    }
}

/// Evicts the least-recently-used cached files in `cache_dir` until total size is <= `max_bytes`.
///
/// Recent in-flight `.part` temp files are preserved, while stale `.part` files older than
/// 10 minutes are removed as crash leftovers (not counted in the returned cached-bytes total).
/// Returns the total number of cached bytes removed.
pub fn evict_cache_lru(cache_dir: &Path, max_bytes: u64) -> std::io::Result<u64> {
    evict_cache_lru_except(cache_dir, max_bytes, None)
}

pub(crate) fn evict_cache_lru_except(
    cache_dir: &Path,
    max_bytes: u64,
    protected: Option<&Path>,
) -> std::io::Result<u64> {
    if !cache_dir.exists() {
        return Ok(0);
    }

    struct CacheEntry {
        path: PathBuf,
        len: u64,
        modified: SystemTime,
    }

    let now = SystemTime::now();
    let mut entries = Vec::new();
    let mut total_bytes: u64 = 0;

    for dir_entry in fs::read_dir(cache_dir)? {
        let dir_entry = dir_entry?;
        let path = dir_entry.path();
        let metadata = match dir_entry.metadata() {
            Ok(meta) if meta.is_file() => meta,
            _ => continue,
        };
        let modified = metadata.modified().unwrap_or(UNIX_EPOCH);
        if path.extension().and_then(|s| s.to_str()) == Some("part") {
            let is_stale = now
                .duration_since(modified)
                .is_ok_and(|age| age >= STALE_PART_MAX_AGE);
            if is_stale {
                if let Err(err) = fs::remove_file(&path) {
                    if err.kind() != ErrorKind::NotFound {
                        warn!(path = %path.display(), error = %err, "failed to remove stale .part file");
                    }
                }
            }
            continue;
        }
        let len = metadata.len();
        total_bytes = total_bytes.saturating_add(len);
        entries.push(CacheEntry {
            path,
            len,
            modified,
        });
    }

    if total_bytes <= max_bytes {
        return Ok(0);
    }

    entries.sort_by(|a, b| a.modified.cmp(&b.modified).then_with(|| a.path.cmp(&b.path)));

    let mut evicted_bytes: u64 = 0;
    for entry in entries {
        if total_bytes <= max_bytes {
            break;
        }
        if protected.is_some_and(|p| p == entry.path) {
            continue;
        }
        match fs::remove_file(&entry.path) {
            Ok(()) => {
                total_bytes = total_bytes.saturating_sub(entry.len);
                evicted_bytes = evicted_bytes.saturating_add(entry.len);
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {
                total_bytes = total_bytes.saturating_sub(entry.len);
            }
            Err(err) => return Err(err),
        }
    }

    Ok(evicted_bytes)
}

pub fn sanitize_track_id(id: &str) -> Result<String, SourceError> {
    if id.is_empty()
        || id.len() > MAX_TRACK_ID_LEN
        || !id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return Err(SourceError::InvalidId(id.to_owned()));
    }
    Ok(id.to_owned())
}

fn select_matching_track(tracks: Vec<AudiusTrack>, candidate: &CandidateTrack) -> Option<AudiusTrack> {
    let target_title = normalize_text(&candidate.title);
    let target_artist = normalize_text(&candidate.artist);
    let target_isrc = candidate
        .isrc
        .as_deref()
        .map(normalize_isrc)
        .filter(|s| !s.is_empty());

    let mut title_artist_match = None;

    for track in tracks {
        if !track.is_streamable {
            continue;
        }

        if let (Some(target), Some(track_isrc)) = (target_isrc.as_deref(), track.isrc.as_deref()) {
            let normalized = normalize_isrc(track_isrc);
            if !normalized.is_empty() && normalized == target {
                return Some(track);
            }
        }

        if title_artist_match.is_none()
            && !target_title.is_empty()
            && !target_artist.is_empty()
            && normalize_text(&track.title) == target_title
        {
            let name_matches = normalize_text(&track.user.name) == target_artist;
            let handle_matches = track
                .user
                .handle
                .as_deref()
                .is_some_and(|handle| normalize_text(handle) == target_artist);
            if name_matches || handle_matches {
                title_artist_match = Some(track);
            }
        }
    }

    title_artist_match
}

fn build_resolved_audio(
    path: PathBuf,
    safe_id: String,
    hit: AudiusTrack,
    candidate: &CandidateTrack,
) -> ResolvedAudio {
    let external_url = hit.permalink.and_then(|permalink| {
        let trimmed = permalink.trim();
        if trimmed.is_empty() {
            None
        } else if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
            Some(trimmed.to_owned())
        } else if trimmed.starts_with('/') {
            Some(format!("https://audius.co{trimmed}"))
        } else {
            Some(format!("https://audius.co/{trimmed}"))
        }
    });

    let cover_url = hit
        .artwork
        .and_then(|art| art.medium.or(art.large).or(art.small))
        .or_else(|| candidate.cover_url.clone());

    ResolvedAudio {
        path,
        title: hit.title,
        artist: hit.user.name,
        source_kind: "audius".to_owned(),
        source_ref: safe_id,
        isrc: hit.isrc.or_else(|| candidate.isrc.clone()),
        spotify_url: candidate.spotify_url.clone(),
        cover_url,
        external_url,
    }
}

fn temp_part_path(cache_dir: &Path, safe_id: &str) -> PathBuf {
    let nonce = TEMP_FILE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    cache_dir.join(format!(
        "audius-{safe_id}.{}-{nanos}-{nonce}.part",
        std::process::id()
    ))
}

pub(crate) async fn stream_to_part_file(
    response: &mut reqwest::Response,
    part_path: &Path,
    max_file_bytes: u64,
) -> std::io::Result<u64> {
    if let Some(content_len) = response.content_length() {
        if content_len > max_file_bytes {
            return Err(std::io::Error::new(
                ErrorKind::InvalidData,
                format!("Audius stream Content-Length {content_len} exceeds cap {max_file_bytes}"),
            ));
        }
    }

    let mut file = tokio::fs::File::create(part_path).await?;
    let mut written: u64 = 0;

    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|err| std::io::Error::other(err.to_string()))?
    {
        let next = written.checked_add(chunk.len() as u64).ok_or_else(|| {
            std::io::Error::new(ErrorKind::InvalidData, "Audius stream size overflow")
        })?;
        if next > max_file_bytes {
            return Err(std::io::Error::new(
                ErrorKind::InvalidData,
                format!("Audius stream exceeds per-file cap {max_file_bytes} bytes"),
            ));
        }
        file.write_all(&chunk).await?;
        written = next;
    }

    file.flush().await?;
    Ok(written)
}

pub(crate) fn touch_mtime(path: &Path) {
    match OpenOptions::new().write(true).open(path) {
        Ok(file) => {
            if let Err(err) = file.set_modified(SystemTime::now()) {
                debug!(path = %path.display(), error = %err, "failed to update cache file mtime");
            }
        }
        Err(err) => {
            debug!(path = %path.display(), error = %err, "failed to open cache file to touch mtime");
        }
    }
}

fn meets_audius_quality_bar(track: &AudiusTrack) -> bool {
    let has_metrics = track.play_count.is_some()
        || track.favorite_count.is_some()
        || track.repost_count.is_some();
    if !has_metrics {
        return true;
    }
    track.user.is_verified == Some(true)
        || track.play_count.unwrap_or(0) >= MIN_SEED_PLAYS
        || track.favorite_count.unwrap_or(0) >= MIN_SEED_FAVORITES
        || track.repost_count.unwrap_or(0) >= MIN_SEED_REPOSTS
}

fn audius_engagement_score(track: &AudiusTrack) -> u64 {
    let plays = track.play_count.unwrap_or(0) / 10;
    let favs = track.favorite_count.unwrap_or(0).saturating_mul(10);
    let reposts = track.repost_count.unwrap_or(0).saturating_mul(15);
    let verified_bonus = if track.user.is_verified == Some(true) {
        500
    } else {
        0
    };
    let artwork_bonus = if track.artwork.is_some() { 50 } else { 0 };
    plays
        .saturating_add(favs)
        .saturating_add(reposts)
        .saturating_add(verified_bonus)
        .saturating_add(artwork_bonus)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn part_file_guard_removes_on_drop_and_keeps_when_disarmed() {
        let dir = std::env::temp_dir().join(format!(
            "spotify-radio-part-guard-{}",
            std::process::id()
        ));
        fs::create_dir_all(&dir).unwrap();

        let dropped_path = dir.join("dropped.part");
        fs::write(&dropped_path, b"partial").unwrap();
        {
            let _guard = PartFileGuard::new(dropped_path.clone());
        }
        assert!(!dropped_path.exists(), "dropping armed guard must delete .part");

        let kept_path = dir.join("kept.part");
        fs::write(&kept_path, b"complete").unwrap();
        {
            let mut guard = PartFileGuard::new(kept_path.clone());
            guard.disarm();
        }
        assert!(kept_path.exists(), "disarmed guard must preserve file");

        let _ = fs::remove_dir_all(&dir);
    }
}
