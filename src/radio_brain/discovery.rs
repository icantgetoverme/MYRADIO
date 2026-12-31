use std::time::Duration;

use reqwest::Client;
use serde_json::Value;
use tracing::debug;

use super::DiscoveryCandidate;

const LASTFM_BASE_URL: &str = "https://ws.audioscrobbler.com/2.0";
const LISTENBRAINZ_BASE_URL: &str = "https://labs.api.listenbrainz.org";
const LISTENBRAINZ_SIMILAR_ALGORITHM: &str =
    "session_based_days_7500_session_300_contribution_5_threshold_10_limit_100_filter_True_skip_30";
const REQUEST_TIMEOUT_SECS: u64 = 5;
const MAX_SIMILAR_RESULTS: &str = "10";

/// Fetches similar tracks from Last.fm (when `lastfm_key` is provided) with ListenBrainz fallback.
/// Always degrades gracefully to an empty vector on network, auth, or parsing errors.
pub async fn fetch_similar_tracks(
    artist: &str,
    title: &str,
    lastfm_key: Option<&str>,
) -> Vec<DiscoveryCandidate> {
    let client = match Client::builder()
        .timeout(Duration::from_secs(REQUEST_TIMEOUT_SECS))
        .build()
    {
        Ok(client) => client,
        Err(err) => {
            debug!(error = %err, "failed to build HTTP client for discovery");
            return Vec::new();
        }
    };

    fetch_similar_tracks_with_client(
        &client,
        LASTFM_BASE_URL,
        LISTENBRAINZ_BASE_URL,
        artist,
        title,
        lastfm_key,
    )
    .await
}

/// Testable discovery fetch helper allowing custom HTTP client and base URLs.
pub async fn fetch_similar_tracks_with_client(
    client: &Client,
    lastfm_base_url: &str,
    listenbrainz_base_url: &str,
    artist: &str,
    title: &str,
    lastfm_key: Option<&str>,
) -> Vec<DiscoveryCandidate> {
    let artist = artist.trim();
    let title = title.trim();
    if artist.is_empty() {
        return Vec::new();
    }

    if let Some(api_key) = lastfm_key.map(str::trim).filter(|k| !k.is_empty()) {
        if !title.is_empty() {
            let tracks = fetch_lastfm_similar_tracks(client, lastfm_base_url, artist, title, api_key)
                .await;
            if !tracks.is_empty() {
                return tracks;
            }
        }

        let artists = fetch_lastfm_similar_artists(client, lastfm_base_url, artist, api_key).await;
        if !artists.is_empty() {
            return artists;
        }
    }

    fetch_listenbrainz_similar(client, listenbrainz_base_url, artist, title).await
}

async fn fetch_lastfm_similar_tracks(
    client: &Client,
    base_url: &str,
    artist: &str,
    title: &str,
    api_key: &str,
) -> Vec<DiscoveryCandidate> {
    let response = match client
        .get(base_url.trim_end_matches('/'))
        .query(&[
            ("method", "track.getSimilar"),
            ("artist", artist),
            ("track", title),
            ("api_key", api_key),
            ("format", "json"),
            ("limit", MAX_SIMILAR_RESULTS),
        ])
        .send()
        .await
    {
        Ok(resp) => resp,
        Err(err) => {
            debug!(status = ?err.status(), "lastfm track.getSimilar request failed");
            return Vec::new();
        }
    };

    if !response.status().is_success() {
        debug!(status = %response.status(), "lastfm track.getSimilar returned non-success status");
        return Vec::new();
    }

    match response.text().await {
        Ok(body) => parse_lastfm_similar_tracks(&body),
        Err(_) => Vec::new(),
    }
}

async fn fetch_lastfm_similar_artists(
    client: &Client,
    base_url: &str,
    artist: &str,
    api_key: &str,
) -> Vec<DiscoveryCandidate> {
    let response = match client
        .get(base_url.trim_end_matches('/'))
        .query(&[
            ("method", "artist.getSimilar"),
            ("artist", artist),
            ("api_key", api_key),
            ("format", "json"),
            ("limit", MAX_SIMILAR_RESULTS),
        ])
        .send()
        .await
    {
        Ok(resp) => resp,
        Err(err) => {
            debug!(status = ?err.status(), "lastfm artist.getSimilar request failed");
            return Vec::new();
        }
    };

    if !response.status().is_success() {
        debug!(status = %response.status(), "lastfm artist.getSimilar returned non-success status");
        return Vec::new();
    }

    match response.text().await {
        Ok(body) => parse_lastfm_similar_artists(&body),
        Err(_) => Vec::new(),
    }
}

async fn fetch_listenbrainz_similar(
    client: &Client,
    base_url: &str,
    artist: &str,
    title: &str,
) -> Vec<DiscoveryCandidate> {
    let base = base_url.trim_end_matches('/');
    let mapping_url = format!("{base}/mbid-mapping/json");
    let mapping_resp = match client
        .get(&mapping_url)
        .query(&[("artist_credit_name", artist), ("recording_name", title)])
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => resp,
        Ok(resp) => {
            debug!(status = %resp.status(), "listenbrainz mbid-mapping returned non-success status");
            return Vec::new();
        }
        Err(err) => {
            debug!(status = ?err.status(), "listenbrainz mbid-mapping request failed");
            return Vec::new();
        }
    };

    let Ok(mapping_body) = mapping_resp.text().await else {
        return Vec::new();
    };
    let Ok(mapping_json) = serde_json::from_str::<Value>(&mapping_body) else {
        return Vec::new();
    };
    let mapping_entry = mapping_json
        .as_array()
        .and_then(|arr| arr.first())
        .unwrap_or(&mapping_json);

    let recording_mbid = extract_non_empty_str(mapping_entry, "recording_mbid");
    let artist_mbid = mapping_entry
        .get("artist_mbids")
        .and_then(Value::as_array)
        .and_then(|arr| arr.iter().find_map(Value::as_str))
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let (sim_url, param_name, mbid) = if let Some(rec_mbid) = recording_mbid {
        (
            format!("{base}/similar-recordings/json"),
            "recording_mbids",
            rec_mbid,
        )
    } else if let Some(art_mbid) = artist_mbid {
        (
            format!("{base}/similar-artists/json"),
            "artist_mbids",
            art_mbid,
        )
    } else {
        return Vec::new();
    };

    let sim_resp = match client
        .get(&sim_url)
        .query(&[
            (param_name, mbid),
            ("algorithm", LISTENBRAINZ_SIMILAR_ALGORITHM),
        ])
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => resp,
        Ok(resp) => {
            debug!(status = %resp.status(), "listenbrainz similarity endpoint returned non-success status");
            return Vec::new();
        }
        Err(err) => {
            debug!(status = ?err.status(), "listenbrainz similarity request failed");
            return Vec::new();
        }
    };

    match sim_resp.text().await {
        Ok(body) => parse_listenbrainz_similar(&body),
        Err(_) => Vec::new(),
    }
}

/// Parses a Last.fm `track.getSimilar` JSON payload into sorted discovery candidates.
pub fn parse_lastfm_similar_tracks(body: &str) -> Vec<DiscoveryCandidate> {
    let Ok(root) = serde_json::from_str::<Value>(body) else {
        return Vec::new();
    };
    let Some(items) = root
        .get("similartracks")
        .and_then(|st| st.get("track"))
        .and_then(Value::as_array)
    else {
        return Vec::new();
    };

    let mut results = Vec::new();
    for item in items {
        let Some(title) = extract_non_empty_str(item, "name") else {
            continue;
        };
        let Some(artist) = item
            .get("artist")
            .and_then(|a| extract_non_empty_str(a, "name"))
        else {
            continue;
        };
        let score = parse_score(item.get("match"));
        results.push(DiscoveryCandidate {
            title: title.to_owned(),
            artist: artist.to_owned(),
            score,
            source: "lastfm".to_owned(),
        });
    }

    sort_candidates(&mut results);
    results
}

/// Parses a Last.fm `artist.getSimilar` JSON payload into sorted artist-level discovery candidates.
pub fn parse_lastfm_similar_artists(body: &str) -> Vec<DiscoveryCandidate> {
    let Ok(root) = serde_json::from_str::<Value>(body) else {
        return Vec::new();
    };
    let Some(items) = root
        .get("similarartists")
        .and_then(|sa| sa.get("artist"))
        .and_then(Value::as_array)
    else {
        return Vec::new();
    };

    let mut results = Vec::new();
    for item in items {
        let Some(artist) = extract_non_empty_str(item, "name") else {
            continue;
        };
        let score = parse_score(item.get("match"));
        results.push(DiscoveryCandidate {
            title: String::new(),
            artist: artist.to_owned(),
            score,
            source: "lastfm_artist".to_owned(),
        });
    }

    sort_candidates(&mut results);
    results
}

/// Parses a ListenBrainz Labs `similar-recordings/json` or `similar-artists/json` array payload.
pub fn parse_listenbrainz_similar(body: &str) -> Vec<DiscoveryCandidate> {
    let Ok(items) = serde_json::from_str::<Vec<Value>>(body) else {
        return Vec::new();
    };

    let mut results = Vec::new();
    for item in &items {
        let score = parse_score(item.get("score"));
        if let (Some(title), Some(artist)) = (
            extract_non_empty_str(item, "recording_name"),
            extract_non_empty_str(item, "artist_credit_name"),
        ) {
            results.push(DiscoveryCandidate {
                title: title.to_owned(),
                artist: artist.to_owned(),
                score,
                source: "listenbrainz".to_owned(),
            });
        } else if let Some(artist) = extract_non_empty_str(item, "name") {
            results.push(DiscoveryCandidate {
                title: String::new(),
                artist: artist.to_owned(),
                score,
                source: "listenbrainz_artist".to_owned(),
            });
        }
    }

    sort_candidates(&mut results);
    results
}

fn extract_non_empty_str<'a>(obj: &'a Value, field: &str) -> Option<&'a str> {
    obj.get(field)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

fn parse_score(value: Option<&Value>) -> f64 {
    let parsed = match value {
        Some(Value::Number(n)) => n.as_f64(),
        Some(Value::String(s)) => s.trim().parse::<f64>().ok(),
        _ => None,
    };
    match parsed {
        Some(v) if v.is_finite() => v.max(0.0),
        _ => 0.0,
    }
}

fn sort_candidates(candidates: &mut [DiscoveryCandidate]) {
    candidates.sort_by(|a, b| {
        b.score
            .total_cmp(&a.score)
            .then_with(|| a.artist.cmp(&b.artist))
            .then_with(|| a.title.cmp(&b.title))
    });
}
