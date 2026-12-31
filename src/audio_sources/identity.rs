use std::path::Path;
use std::time::Duration;

use reqwest::header::USER_AGENT;
use reqwest::{Client, StatusCode};
use serde::Deserialize;
use thiserror::Error;
use tokio::process::Command;
use tracing::{debug, warn};

use super::{normalize_isrc, ResolvedAudio};

const DEFAULT_MUSICBRAINZ_BASE_URL: &str = "https://musicbrainz.org";
const DEFAULT_ODESLI_BASE_URL: &str = "https://api.song.link";
const DEFAULT_ACOUSTID_BASE_URL: &str = "https://api.acoustid.org";
const DEFAULT_FPCALC_BIN: &str = "fpcalc";
const MUSICBRAINZ_USER_AGENT: &str = "spotify-radio/0.1.0 (https://github.com/spotify-radio)";
const REQUEST_TIMEOUT_SECS: u64 = 8;
const MIN_ACOUSTID_SCORE: f64 = 0.5;

#[derive(Debug, Error)]
pub enum IdentityError {
    #[error("http client initialization error: {0}")]
    HttpClient(#[from] reqwest::Error),
}

#[derive(Debug, Clone, Copy)]
pub struct IdentityEndpoints<'a> {
    pub musicbrainz_base_url: &'a str,
    pub odesli_base_url: &'a str,
    pub acoustid_base_url: &'a str,
    pub fpcalc_bin: &'a str,
}

impl Default for IdentityEndpoints<'static> {
    fn default() -> Self {
        Self {
            musicbrainz_base_url: DEFAULT_MUSICBRAINZ_BASE_URL,
            odesli_base_url: DEFAULT_ODESLI_BASE_URL,
            acoustid_base_url: DEFAULT_ACOUSTID_BASE_URL,
            fpcalc_bin: DEFAULT_FPCALC_BIN,
        }
    }
}

#[derive(Debug, Deserialize)]
struct OdesliResponse {
    #[serde(rename = "linksByPlatform")]
    links_by_platform: Option<OdesliPlatforms>,
}

#[derive(Debug, Deserialize)]
struct OdesliPlatforms {
    spotify: Option<OdesliLink>,
}

#[derive(Debug, Deserialize)]
struct OdesliLink {
    url: Option<String>,
}

#[derive(Debug, Deserialize)]
struct MbSearchResponse {
    #[serde(default)]
    recordings: Vec<MbRecordingSummary>,
}

#[derive(Debug, Deserialize)]
struct MbRecordingSummary {
    id: String,
}

#[derive(Debug, Deserialize)]
struct MbRecordingDetail {
    #[serde(default)]
    relations: Vec<MbRelation>,
}

#[derive(Debug, Deserialize)]
struct MbRelation {
    url: Option<MbRelationUrl>,
}

#[derive(Debug, Deserialize)]
struct MbRelationUrl {
    resource: Option<String>,
}

#[derive(Debug, Deserialize)]
struct FpcalcOutput {
    duration: f64,
    fingerprint: String,
}

#[derive(Debug, Deserialize)]
struct AcoustIdResponse {
    status: Option<String>,
    #[serde(default)]
    results: Vec<AcoustIdResult>,
}

#[derive(Debug, Deserialize)]
struct AcoustIdResult {
    #[serde(default)]
    score: f64,
    #[serde(default)]
    recordings: Vec<AcoustIdRecording>,
}

#[derive(Debug, Deserialize)]
struct AcoustIdRecording {
    id: Option<String>,
    #[serde(default)]
    isrcs: Vec<String>,
}

/// Resolves a canonical `https://open.spotify.com/track/...` URL for a resolved audio track.
///
/// Order: existing valid Spotify URL -> Odesli on `external_url` -> MusicBrainz (ISRC then
/// artist+title) + `url-rels`/Odesli -> optional `fpcalc` + AcoustID fallback when `acoustid_key`
/// is provided and `track.isrc` is missing. Lookup misses and upstream failures degrade cleanly
/// to `Ok(None)`.
pub async fn resolve_spotify_url(
    track: &ResolvedAudio,
    acoustid_key: Option<&str>,
) -> Result<Option<String>, IdentityError> {
    let client = Client::builder()
        .timeout(Duration::from_secs(REQUEST_TIMEOUT_SECS))
        .build()?;
    let endpoints = IdentityEndpoints::default();
    resolve_spotify_url_with_endpoints(&client, &endpoints, track, acoustid_key).await
}

/// Testable resolver accepting a custom HTTP client and mockable API/binary endpoints.
pub async fn resolve_spotify_url_with_endpoints(
    client: &Client,
    endpoints: &IdentityEndpoints<'_>,
    track: &ResolvedAudio,
    acoustid_key: Option<&str>,
) -> Result<Option<String>, IdentityError> {
    if let Some(url) = track
        .spotify_url
        .as_deref()
        .map(str::trim)
        .filter(|u| is_valid_spotify_track_url(u))
    {
        return Ok(Some(url.to_owned()));
    }

    if let Some(ext_url) = track
        .external_url
        .as_deref()
        .map(str::trim)
        .filter(|u| !u.is_empty())
    {
        if let Some(url) = lookup_odesli(client, endpoints.odesli_base_url, ext_url).await {
            return Ok(Some(url));
        }
    }

    if let Some(url) = resolve_via_musicbrainz(
        client,
        endpoints.musicbrainz_base_url,
        endpoints.odesli_base_url,
        track.isrc.as_deref(),
        Some(track.artist.as_str()),
        Some(track.title.as_str()),
    )
    .await
    {
        return Ok(Some(url));
    }

    if track.isrc.is_none() {
        if let Some(key) = acoustid_key.map(str::trim).filter(|k| !k.is_empty()) {
            if let Some(url) = resolve_via_acoustid(client, endpoints, &track.path, key).await {
                return Ok(Some(url));
            }
        }
    }

    Ok(None)
}

fn is_valid_spotify_track_url(url: &str) -> bool {
    let Some(rest) = url.strip_prefix("https://open.spotify.com/track/") else {
        return false;
    };
    let track_id = rest.split(['?', '/', '#']).next().unwrap_or("");
    !track_id.is_empty() && track_id.chars().all(|c| c.is_ascii_alphanumeric())
}

fn is_valid_mbid(mbid: &str) -> bool {
    !mbid.is_empty()
        && mbid.len() <= 64
        && mbid.chars().all(|c| c.is_ascii_hexdigit() || c == '-')
}

fn escape_lucene_phrase(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for ch in value.chars() {
        if ch == '\\' || ch == '"' {
            escaped.push('\\');
        }
        escaped.push(ch);
    }
    escaped
}

async fn lookup_odesli(client: &Client, odesli_base_url: &str, target_url: &str) -> Option<String> {
    let url = format!(
        "{}/v1-alpha.1/links",
        odesli_base_url.trim_end_matches('/')
    );
    let response = match client.get(&url).query(&[("url", target_url)]).send().await {
        Ok(resp) => resp,
        Err(err) => {
            warn!(error = %err, "Odesli lookup request failed");
            return None;
        }
    };

    if response.status() == StatusCode::NOT_FOUND {
        return None;
    }
    if !response.status().is_success() {
        warn!(status = %response.status(), "Odesli lookup returned non-success status");
        return None;
    }

    let body: OdesliResponse = match response.json().await {
        Ok(body) => body,
        Err(err) => {
            warn!(error = %err, "failed to parse Odesli response");
            return None;
        }
    };

    body.links_by_platform
        .and_then(|p| p.spotify)
        .and_then(|s| s.url)
        .map(|u| u.trim().to_owned())
        .filter(|u| is_valid_spotify_track_url(u))
}

async fn resolve_via_musicbrainz(
    client: &Client,
    mb_base_url: &str,
    odesli_base_url: &str,
    isrc: Option<&str>,
    artist: Option<&str>,
    title: Option<&str>,
) -> Option<String> {
    if let Some(clean_isrc) = isrc.map(normalize_isrc).filter(|s| !s.is_empty()) {
        let query = format!("isrc:{clean_isrc}");
        if let Some(url) =
            search_and_resolve_mb_query(client, mb_base_url, odesli_base_url, &query).await
        {
            return Some(url);
        }
    }

    if let (Some(artist), Some(title)) = (
        artist.map(str::trim).filter(|s| !s.is_empty()),
        title.map(str::trim).filter(|s| !s.is_empty()),
    ) {
        let query = format!(
            "artist:\"{}\" AND recording:\"{}\"",
            escape_lucene_phrase(artist),
            escape_lucene_phrase(title)
        );
        if let Some(url) =
            search_and_resolve_mb_query(client, mb_base_url, odesli_base_url, &query).await
        {
            return Some(url);
        }
    }

    None
}

async fn search_and_resolve_mb_query(
    client: &Client,
    mb_base_url: &str,
    odesli_base_url: &str,
    query: &str,
) -> Option<String> {
    let url = format!("{}/ws/2/recording", mb_base_url.trim_end_matches('/'));
    let response = match client
        .get(&url)
        .header(USER_AGENT, MUSICBRAINZ_USER_AGENT)
        .query(&[("query", query), ("fmt", "json"), ("limit", "5")])
        .send()
        .await
    {
        Ok(resp) => resp,
        Err(err) => {
            warn!(error = %err, "MusicBrainz recording search failed");
            return None;
        }
    };

    if response.status() == StatusCode::NOT_FOUND || !response.status().is_success() {
        return None;
    }

    let search: MbSearchResponse = match response.json().await {
        Ok(search) => search,
        Err(err) => {
            warn!(error = %err, "failed to parse MusicBrainz search response");
            return None;
        }
    };

    for recording in search.recordings {
        if let Some(url) =
            resolve_mb_recording_id(client, mb_base_url, odesli_base_url, &recording.id).await
        {
            return Some(url);
        }
    }

    None
}

async fn resolve_mb_recording_id(
    client: &Client,
    mb_base_url: &str,
    odesli_base_url: &str,
    mbid: &str,
) -> Option<String> {
    let trimmed = mbid.trim();
    if !is_valid_mbid(trimmed) {
        return None;
    }

    let url = format!(
        "{}/ws/2/recording/{trimmed}",
        mb_base_url.trim_end_matches('/')
    );
    let response = match client
        .get(&url)
        .header(USER_AGENT, MUSICBRAINZ_USER_AGENT)
        .query(&[("inc", "url-rels"), ("fmt", "json")])
        .send()
        .await
    {
        Ok(resp) => resp,
        Err(err) => {
            warn!(error = %err, "MusicBrainz recording lookup failed");
            return None;
        }
    };

    if response.status() == StatusCode::NOT_FOUND || !response.status().is_success() {
        return None;
    }

    let detail: MbRecordingDetail = match response.json().await {
        Ok(detail) => detail,
        Err(err) => {
            warn!(error = %err, "failed to parse MusicBrainz recording detail");
            return None;
        }
    };

    let mut fallback_urls = Vec::new();
    for rel in detail.relations {
        let Some(resource) = rel.url.and_then(|u| u.resource) else {
            continue;
        };
        let resource = resource.trim();
        if is_valid_spotify_track_url(resource) {
            return Some(resource.to_owned());
        }
        if resource.starts_with("https://") || resource.starts_with("http://") {
            fallback_urls.push(resource.to_owned());
        }
    }

    fallback_urls.sort_by_key(|u| {
        if u.contains("deezer.com")
            || u.contains("music.apple.com")
            || u.contains("tidal.com")
            || u.contains("soundcloud.com")
            || u.contains("audius.co")
        {
            0
        } else {
            1
        }
    });

    for candidate_url in fallback_urls {
        if let Some(spotify_url) = lookup_odesli(client, odesli_base_url, &candidate_url).await {
            return Some(spotify_url);
        }
    }

    None
}

async fn resolve_via_acoustid(
    client: &Client,
    endpoints: &IdentityEndpoints<'_>,
    audio_path: &Path,
    acoustid_key: &str,
) -> Option<String> {
    let output = match Command::new(endpoints.fpcalc_bin)
        .arg("-json")
        .arg(audio_path)
        .output()
        .await
    {
        Ok(output) => output,
        Err(err) => {
            debug!(error = %err, "fpcalc invocation failed; skipping AcoustID fallback");
            return None;
        }
    };

    if !output.status.success() {
        debug!(
            code = ?output.status.code(),
            "fpcalc exited non-zero; skipping AcoustID fallback"
        );
        return None;
    }

    let fp: FpcalcOutput = match serde_json::from_slice(&output.stdout) {
        Ok(fp) => fp,
        Err(err) => {
            debug!(error = %err, "failed to parse fpcalc JSON output");
            return None;
        }
    };

    let fingerprint = fp.fingerprint.trim();
    if !fp.duration.is_finite() || fp.duration <= 0.0 || fingerprint.is_empty() {
        return None;
    }
    let duration_secs = fp.duration.round().max(1.0) as u64;
    let duration_str = duration_secs.to_string();

    let url = format!(
        "{}/v2/lookup",
        endpoints.acoustid_base_url.trim_end_matches('/')
    );
    // Never log `acoustid_key`, the full URL, or the reqwest::Error Display text (it may embed query params).
    let response = match client
        .get(&url)
        .query(&[
            ("client", acoustid_key),
            ("meta", "recordings+isrcs"),
            ("duration", duration_str.as_str()),
            ("fingerprint", fingerprint),
        ])
        .send()
        .await
    {
        Ok(resp) => resp,
        Err(err) => {
            warn!(
                is_timeout = err.is_timeout(),
                is_connect = err.is_connect(),
                "AcoustID lookup request failed"
            );
            return None;
        }
    };

    if !response.status().is_success() {
        warn!(status = %response.status(), "AcoustID lookup returned non-success status");
        return None;
    }

    let mut payload: AcoustIdResponse = match response.json().await {
        Ok(payload) => payload,
        Err(_) => {
            warn!("failed to parse AcoustID lookup response");
            return None;
        }
    };

    if payload.status.as_deref() != Some("ok") {
        return None;
    }

    payload.results.retain(|r| r.score.is_finite() && r.score >= MIN_ACOUSTID_SCORE);
    payload
        .results
        .sort_by(|a, b| b.score.total_cmp(&a.score));

    for result in payload.results {
        for rec in result.recordings {
            for isrc in rec.isrcs {
                if let Some(url) = resolve_via_musicbrainz(
                    client,
                    endpoints.musicbrainz_base_url,
                    endpoints.odesli_base_url,
                    Some(&isrc),
                    None,
                    None,
                )
                .await
                {
                    return Some(url);
                }
            }
            if let Some(mbid) = rec.id.as_deref() {
                if let Some(url) = resolve_mb_recording_id(
                    client,
                    endpoints.musicbrainz_base_url,
                    endpoints.odesli_base_url,
                    mbid,
                )
                .await
                {
                    return Some(url);
                }
            }
        }
    }

    None
}
