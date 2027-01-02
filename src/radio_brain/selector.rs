use std::collections::{HashMap, HashSet};

use sqlx::{FromRow, SqlitePool};

use super::mood::build_hourly_profile;
use super::{AnalyzedTrack, BrainError, CandidateTrack, DiscoveryCandidate, HourlyMood};

const RECENT_HISTORY_LIMIT: i64 = 25;
const FAVORITES_THRESHOLD: f64 = 0.70;
const ARTIST_SCORE_WEIGHT: f64 = 0.25;
const CAMELOT_EXACT_BONUS: f64 = 2.5;
const CAMELOT_HARMONIC_BONUS: f64 = 2.0;

#[derive(Debug, Clone, FromRow)]
struct TrackRow {
    track_key: String,
    title: String,
    artist: String,
    spotify_url: Option<String>,
    cover_url: Option<String>,
    isrc: Option<String>,
    source_kind: Option<String>,
    source_ref: Option<String>,
    key_camelot: Option<String>,
}

/// Selects the next track for `hour` using a 70/30 favorites/discovery cadence,
/// avoiding the last 25 played tracks and boosting Camelot-compatible transitions.
///
/// This function runs offline with no external discovery candidates (`&[]`), so it
/// falls back to favorites; callers wanting live 70/30 discovery should fetch
/// candidates via [`super::discovery::fetch_similar_tracks`] and pass them to
/// [`select_next_track_with_discovery`].
pub async fn select_next_track(
    pool: &SqlitePool,
    hour: u8,
    last_track: Option<&AnalyzedTrack>,
) -> Result<CandidateTrack, BrainError> {
    let (history_count,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM play_history")
        .fetch_one(pool)
        .await?;
    let roll = (history_count.rem_euclid(10) as f64) / 10.0;
    select_next_track_with_discovery(pool, hour, last_track, &[], roll).await
}

/// Selects the next track with caller-supplied discovery candidates and deterministic `roll` in `[0.0, 1.0)`.
/// Values `< 0.70` prefer favorites; values `>= 0.70` prefer discovery (falling back to favorites if none are eligible).
pub async fn select_next_track_with_discovery(
    pool: &SqlitePool,
    hour: u8,
    last_track: Option<&AnalyzedTrack>,
    discovery: &[DiscoveryCandidate],
    roll: f64,
) -> Result<CandidateTrack, BrainError> {
    select_next_track_with_exclusions(pool, hour, last_track, discovery, roll, &HashSet::new())
        .await
}

/// Selects the next track like [`select_next_track_with_discovery`] while excluding any track key
/// in `excluded_keys` (such as active lookahead slots or recently failed candidates) from both
/// discovery and mood/Camelot-scored favorite selection.
pub async fn select_next_track_with_exclusions(
    pool: &SqlitePool,
    hour: u8,
    last_track: Option<&AnalyzedTrack>,
    discovery: &[DiscoveryCandidate],
    roll: f64,
    excluded_keys: &HashSet<String>,
) -> Result<CandidateTrack, BrainError> {
    let profile = build_hourly_profile(pool, hour).await?;

    let all_tracks: Vec<TrackRow> = sqlx::query_as(
        "SELECT t.track_key, t.title, t.artist, t.spotify_url, t.cover_url, t.isrc, \
         t.source_kind, t.source_ref, a.key_camelot \
         FROM tracks t \
         LEFT JOIN audio_analysis a ON a.track_key = t.track_key",
    )
    .fetch_all(pool)
    .await?;

    let recent_keys = load_recent_history(pool).await?;
    let mut blocked_set: HashSet<&str> = recent_keys.iter().map(String::as_str).collect();
    for key in excluded_keys {
        blocked_set.insert(key.as_str());
    }
    let last_key_id = last_track.map(|t| t.track_key.as_str());

    if roll >= FAVORITES_THRESHOLD && !discovery.is_empty() {
        if let Some(candidate) = pick_discovery_candidate(
            discovery,
            &all_tracks,
            &blocked_set,
            last_key_id,
            &profile.label,
        ) {
            return Ok(candidate);
        }
    }

    let candidate_tracks: Vec<TrackRow> = all_tracks
        .into_iter()
        .filter(|t| !excluded_keys.contains(&t.track_key))
        .collect();

    if candidate_tracks.is_empty() {
        return Err(BrainError::NoTracksAvailable);
    }

    let picked = pick_favorite_track(
        &candidate_tracks,
        &profile,
        last_track,
        &blocked_set,
        &recent_keys,
    );
    Ok(CandidateTrack {
        track_key: picked.track_key.clone(),
        title: picked.title.clone(),
        artist: picked.artist.clone(),
        spotify_url: picked.spotify_url.clone(),
        cover_url: picked.cover_url.clone(),
        isrc: picked.isrc.clone(),
        source_kind: picked.source_kind.clone(),
        source_ref: picked.source_ref.clone(),
        mood_label: profile.label,
        is_discovery: false,
    })
}

/// Returns `true` if two Camelot wheel keys match exactly, are relative major/minor (`8A` <-> `8B`),
/// or are adjacent ±1 wrapping modulo 12 (`12A` <-> `1A`).
pub fn camelot_compatible(a: &str, b: &str) -> bool {
    let (Some(left), Some(right)) = (parse_camelot(a), parse_camelot(b)) else {
        return false;
    };
    left == right || is_relative_pair(left, right) || is_adjacent_pair(left, right)
}

/// Returns the additive selection score bonus for transitioning from Camelot key `from` to `to`.
pub fn camelot_compatibility_bonus(from: Option<&str>, to: Option<&str>) -> f64 {
    let (Some(a), Some(b)) = (from.and_then(parse_camelot), to.and_then(parse_camelot)) else {
        return 0.0;
    };
    if a == b {
        CAMELOT_EXACT_BONUS
    } else if is_relative_pair(a, b) || is_adjacent_pair(a, b) {
        CAMELOT_HARMONIC_BONUS
    } else {
        0.0
    }
}

fn parse_camelot(raw: &str) -> Option<(u8, char)> {
    let trimmed = raw.trim();
    if trimmed.len() < 2 {
        return None;
    }
    let last = trimmed.chars().last()?.to_ascii_uppercase();
    if last != 'A' && last != 'B' {
        return None;
    }
    let num_str = &trimmed[..trimmed.len() - 1];
    if !num_str.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let num = num_str.parse::<u8>().ok()?;
    (1..=12).contains(&num).then_some((num, last))
}

fn is_relative_pair(a: (u8, char), b: (u8, char)) -> bool {
    a.0 == b.0 && a.1 != b.1
}

fn is_adjacent_pair(a: (u8, char), b: (u8, char)) -> bool {
    if a.1 != b.1 {
        return false;
    }
    let diff = (i16::from(a.0) - i16::from(b.0)).abs();
    diff == 1 || diff == 11
}

async fn load_recent_history(pool: &SqlitePool) -> Result<Vec<String>, sqlx::Error> {
    let rows: Vec<(String,)> = sqlx::query_as(
        "SELECT track_key FROM play_history ORDER BY played_at DESC, id DESC LIMIT ?",
    )
    .bind(RECENT_HISTORY_LIMIT)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|(k,)| k).collect())
}

fn pick_discovery_candidate(
    discovery: &[DiscoveryCandidate],
    tracks: &[TrackRow],
    recent_set: &HashSet<&str>,
    last_track_key: Option<&str>,
    mood_label: &str,
) -> Option<CandidateTrack> {
    let mut ranked: Vec<&DiscoveryCandidate> = discovery.iter().collect();
    ranked.sort_by(|a, b| {
        b.score
            .total_cmp(&a.score)
            .then_with(|| a.artist.cmp(&b.artist))
            .then_with(|| a.title.cmp(&b.title))
    });

    for cand in ranked {
        let artist = cand.artist.trim();
        let title = cand.title.trim();
        if artist.is_empty() {
            continue;
        }

        if title.is_empty() {
            // Artist-only recommendation: resolve to an eligible catalog track by that artist.
            if let Some(matched) = tracks.iter().find(|t| {
                t.artist.eq_ignore_ascii_case(artist)
                    && !recent_set.contains(t.track_key.as_str())
                    && last_track_key != Some(t.track_key.as_str())
            }) {
                return Some(CandidateTrack {
                    track_key: matched.track_key.clone(),
                    title: matched.title.clone(),
                    artist: matched.artist.clone(),
                    spotify_url: matched.spotify_url.clone(),
                    cover_url: matched.cover_url.clone(),
                    isrc: matched.isrc.clone(),
                    source_kind: matched.source_kind.clone(),
                    source_ref: matched.source_ref.clone(),
                    mood_label: mood_label.to_owned(),
                    is_discovery: true,
                });
            }
            continue;
        }

        if let Some(matched) = tracks
            .iter()
            .find(|t| t.artist.eq_ignore_ascii_case(artist) && t.title.eq_ignore_ascii_case(title))
        {
            if recent_set.contains(matched.track_key.as_str())
                || last_track_key == Some(matched.track_key.as_str())
            {
                continue;
            }
            return Some(CandidateTrack {
                track_key: matched.track_key.clone(),
                title: matched.title.clone(),
                artist: matched.artist.clone(),
                spotify_url: matched.spotify_url.clone(),
                cover_url: matched.cover_url.clone(),
                isrc: matched.isrc.clone(),
                source_kind: matched.source_kind.clone(),
                source_ref: matched.source_ref.clone(),
                mood_label: mood_label.to_owned(),
                is_discovery: true,
            });
        }

        let synthetic_key = format!("discovery:{}:{}", slug(artist), slug(title));
        if recent_set.contains(synthetic_key.as_str())
            || last_track_key == Some(synthetic_key.as_str())
        {
            continue;
        }
        return Some(CandidateTrack {
            track_key: synthetic_key,
            title: title.to_owned(),
            artist: artist.to_owned(),
            spotify_url: None,
            cover_url: None,
            isrc: None,
            source_kind: None,
            source_ref: None,
            mood_label: mood_label.to_owned(),
            is_discovery: true,
        });
    }

    None
}

fn has_resolved_source(track: &TrackRow) -> bool {
    track
        .source_kind
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty())
        && track
            .source_ref
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
}

fn pick_favorite_track<'a>(
    tracks: &'a [TrackRow],
    profile: &HourlyMood,
    last_track: Option<&AnalyzedTrack>,
    recent_set: &HashSet<&str>,
    recent_keys: &[String],
) -> &'a TrackRow {
    let track_scores: HashMap<&str, f64> = profile
        .top_tracks
        .iter()
        .map(|(k, s)| (k.as_str(), *s))
        .collect();
    let artist_scores: HashMap<&str, f64> = profile
        .top_artists
        .iter()
        .map(|(a, s)| (a.as_str(), *s))
        .collect();
    let last_key = last_track.and_then(|t| t.key_camelot.as_deref());
    let last_track_id = last_track.map(|t| t.track_key.as_str());

    let score_track = |t: &TrackRow| -> f64 {
        let track_score = track_scores.get(t.track_key.as_str()).copied().unwrap_or(0.0);
        let artist_score = artist_scores.get(t.artist.as_str()).copied().unwrap_or(0.0);
        let camelot = camelot_compatibility_bonus(last_key, t.key_camelot.as_deref());
        track_score + artist_score * ARTIST_SCORE_WEIGHT + camelot
    };

    // Prefer tracks with a known resolved source_kind/source_ref when any exist,
    // so playback never stalls trying unmatched metadata-only rows.
    let playable: Vec<&TrackRow> = tracks.iter().filter(|t| has_resolved_source(t)).collect();
    let pool: Vec<&TrackRow> = if playable.is_empty() {
        tracks.iter().collect()
    } else {
        playable
    };

    let eligible: Vec<&TrackRow> = pool
        .iter()
        .copied()
        .filter(|t| {
            !recent_set.contains(t.track_key.as_str())
                && last_track_id != Some(t.track_key.as_str())
        })
        .collect();

    if let Some(best) = eligible.into_iter().max_by(|a, b| {
        score_track(a)
            .total_cmp(&score_track(b))
            .then_with(|| b.track_key.cmp(&a.track_key))
    }) {
        return best;
    }

    // Fallback when catalog is exhausted by recent-25 / last-track filters:
    // choose the oldest most-recent play among pooled tracks so we rotate gracefully.
    let mut most_recent_pos: HashMap<&str, usize> = HashMap::new();
    for (idx, key) in recent_keys.iter().enumerate() {
        most_recent_pos.entry(key.as_str()).or_insert(idx);
    }

    pool.into_iter()
        .max_by(|a, b| {
            let a_not_last = last_track_id != Some(a.track_key.as_str());
            let b_not_last = last_track_id != Some(b.track_key.as_str());
            let a_age = most_recent_pos
                .get(a.track_key.as_str())
                .copied()
                .unwrap_or(usize::MAX);
            let b_age = most_recent_pos
                .get(b.track_key.as_str())
                .copied()
                .unwrap_or(usize::MAX);

            a_not_last
                .cmp(&b_not_last)
                .then_with(|| a_age.cmp(&b_age))
                .then_with(|| score_track(a).total_cmp(&score_track(b)))
                .then_with(|| b.track_key.cmp(&a.track_key))
        })
        .unwrap_or(&tracks[0])
}

fn slug(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut prev_dash = false;
    for ch in raw.chars() {
        if ch.is_alphanumeric() {
            for lower in ch.to_lowercase() {
                out.push(lower);
            }
            prev_dash = false;
        } else if !prev_dash && !out.is_empty() {
            out.push('-');
            prev_dash = true;
        }
    }
    if out.ends_with('-') {
        out.pop();
    }
    out
}
