use std::collections::HashMap;

use chrono::{DateTime, Duration, SecondsFormat, Timelike, Utc};
use sqlx::{FromRow, SqlitePool};
use tracing::debug;

use super::{BrainError, HourlyMood};

const LOOKBACK_DAYS: i64 = 365;
const EXACT_HOUR_WEIGHT: f64 = 1.0;
const ADJACENT_HOUR_WEIGHT: f64 = 0.25;
const SKIP_PENALTY: f64 = 0.5;

#[derive(Debug, FromRow)]
struct ListenRow {
    played_at: String,
    track_key: String,
    artist: String,
    skipped: i64,
    bpm: Option<f64>,
}

/// Builds the listening mood profile for `hour` (0..=23 UTC) using the rolling last 365 days.
pub async fn build_hourly_profile(pool: &SqlitePool, hour: u8) -> Result<HourlyMood, BrainError> {
    build_hourly_profile_at(pool, hour, Utc::now()).await
}

/// Builds the listening mood profile for `hour` (0..=23 UTC) relative to `now`.
pub async fn build_hourly_profile_at(
    pool: &SqlitePool,
    hour: u8,
    now: DateTime<Utc>,
) -> Result<HourlyMood, BrainError> {
    if hour > 23 {
        return Err(BrainError::InvalidHour(hour));
    }

    let cutoff = now - Duration::days(LOOKBACK_DAYS);
    // 1-day margin covers arbitrary RFC 3339 timezone offsets and fractional-second ordering;
    // the exact UTC cutoff is enforced after parsing below.
    let sql_lower_bound = (cutoff - Duration::days(1)).to_rfc3339_opts(SecondsFormat::Secs, true);
    let rows: Vec<ListenRow> = sqlx::query_as(
        "SELECT l.played_at, l.track_key, t.artist, l.skipped, a.bpm \
         FROM listens l \
         INNER JOIN tracks t ON t.track_key = l.track_key \
         LEFT JOIN audio_analysis a ON a.track_key = l.track_key \
         WHERE l.played_at >= ?",
    )
    .bind(&sql_lower_bound)
    .fetch_all(pool)
    .await?;

    let mut artist_scores: HashMap<String, f64> = HashMap::new();
    let mut track_scores: HashMap<String, f64> = HashMap::new();
    let mut bpm_weighted_sum = 0.0;
    let mut bpm_weight_total = 0.0;

    for row in rows {
        let Ok(parsed) = DateTime::parse_from_rfc3339(row.played_at.trim()) else {
            debug!(played_at = %row.played_at, "skipping listen with invalid RFC 3339 timestamp");
            continue;
        };
        let played_utc = parsed.with_timezone(&Utc);
        if played_utc < cutoff || played_utc > now {
            continue;
        }

        let listen_hour = played_utc.hour() as u8;
        let Some(hour_weight) = hour_window_weight(listen_hour, hour) else {
            continue;
        };

        let delta = if row.skipped == 0 {
            if let Some(bpm) = row.bpm {
                if bpm.is_finite() && bpm > 0.0 {
                    bpm_weighted_sum += bpm * hour_weight;
                    bpm_weight_total += hour_weight;
                }
            }
            hour_weight
        } else {
            -SKIP_PENALTY * hour_weight
        };

        *artist_scores.entry(row.artist).or_insert(0.0) += delta;
        *track_scores.entry(row.track_key).or_insert(0.0) += delta;
    }

    let avg_bpm = (bpm_weight_total > 0.0).then_some(bpm_weighted_sum / bpm_weight_total);
    let label = derive_mood_label(hour, avg_bpm);
    let top_artists = sort_scores(artist_scores);
    let top_tracks = sort_scores(track_scores);

    Ok(HourlyMood {
        hour,
        label,
        avg_bpm,
        top_artists,
        top_tracks,
    })
}

fn hour_window_weight(listen_hour: u8, target_hour: u8) -> Option<f64> {
    let diff = (i16::from(listen_hour) - i16::from(target_hour)).abs();
    let wrapped = diff.min(24 - diff);
    match wrapped {
        0 => Some(EXACT_HOUR_WEIGHT),
        1 => Some(ADJACENT_HOUR_WEIGHT),
        _ => None,
    }
}

fn sort_scores(scores: HashMap<String, f64>) -> Vec<(String, f64)> {
    let mut ranked: Vec<(String, f64)> = scores.into_iter().collect();
    ranked.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    ranked
}

pub(crate) fn derive_mood_label(hour: u8, avg_bpm: Option<f64>) -> String {
    let period = match hour {
        6..=11 => "morning",
        12..=17 => "afternoon",
        18..=21 => "evening",
        _ => "night",
    };

    match avg_bpm {
        Some(bpm) if bpm.is_finite() && bpm > 0.0 => {
            let energy = if bpm < 95.0 {
                "chill"
            } else if bpm >= 120.0 {
                "energetic"
            } else {
                "balanced"
            };
            format!("{energy} {period}")
        }
        _ => period.to_owned(),
    }
}
