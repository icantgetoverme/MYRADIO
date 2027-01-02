use std::path::PathBuf;
use std::time::Duration;

use sqlx::SqlitePool;
use tokio::time::MissedTickBehavior;
use tracing::{info, warn};

use crate::config::Config;

use super::audius::AudiusSource;
use super::jamendo::JamendoSource;
use super::local::scan_local_library;

const CATALOG_REFRESH_INTERVAL: Duration = Duration::from_secs(6 * 60 * 60);
const AUDIUS_PER_GENRE_LIMIT: usize = 15;
const JAMENDO_PER_TAG_LIMIT: usize = 10;
const JAMENDO_DEFAULT_TAGS: &[&str] = &["hiphop", "electronic", "lofi"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeedTrack {
    pub track_key: String,
    pub title: String,
    pub artist: String,
    pub album: Option<String>,
    pub duration_ms: Option<i64>,
    pub isrc: Option<String>,
    pub cover_url: Option<String>,
    pub source_kind: String,
    pub source_ref: String,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CatalogSyncStats {
    pub local_indexed: usize,
    pub audius_seeded: usize,
    pub jamendo_seeded: usize,
}

/// Spawns a background task that indexes local files and seeds playable tracks from
/// Audius (and Jamendo when configured) immediately at startup and every 6 hours.
pub fn spawn_catalog_feeder(pool: SqlitePool, config: Config) {
    tokio::spawn(async move {
        let max_bytes = config.cache_max_mb.saturating_mul(1024 * 1024);
        let audius = AudiusSource::new(PathBuf::from(&config.cache_dir), max_bytes);
        let jamendo = config
            .jamendo_client_id
            .clone()
            .map(|cid| JamendoSource::new(cid, PathBuf::from(&config.cache_dir), max_bytes));

        let mut interval = tokio::time::interval(CATALOG_REFRESH_INTERVAL);
        interval.set_missed_tick_behavior(MissedTickBehavior::Skip);

        loop {
            interval.tick().await;
            let stats = sync_catalog_once(&pool, &config, &audius, jamendo.as_ref()).await;
            info!(
                local_indexed = stats.local_indexed,
                audius_seeded = stats.audius_seeded,
                jamendo_seeded = stats.jamendo_seeded,
                "catalog sync complete"
            );
        }
    });
}

/// Runs a single catalog sync pass: indexes `LOCAL_MUSIC_DIR`, seeds Audius trending tracks
/// for configured genres, and seeds Jamendo popular CC tracks when configured.
pub async fn sync_catalog_once(
    pool: &SqlitePool,
    config: &Config,
    audius: &AudiusSource,
    jamendo: Option<&JamendoSource>,
) -> CatalogSyncStats {
    let mut stats = CatalogSyncStats::default();

    let music_dir = PathBuf::from(&config.local_music_dir);
    let local_tracks = tokio::task::spawn_blocking(move || scan_local_library(&music_dir))
        .await
        .unwrap_or_else(|err| {
            warn!(error = %err, "local library indexing task panicked");
            Vec::new()
        });
    stats.local_indexed = upsert_seed_tracks(pool, &local_tracks).await;

    if config.audius_trending_enabled {
        let mut audius_tracks = Vec::new();
        if config.audius_genres.is_empty() {
            audius_tracks.extend(
                audius
                    .fetch_trending_tracks(None, AUDIUS_PER_GENRE_LIMIT)
                    .await,
            );
        } else {
            for genre in &config.audius_genres {
                audius_tracks.extend(
                    audius
                        .fetch_trending_tracks(Some(genre.as_str()), AUDIUS_PER_GENRE_LIMIT)
                        .await,
                );
            }
        }
        stats.audius_seeded = upsert_seed_tracks(pool, &audius_tracks).await;
    }

    if let Some(jamendo_src) = jamendo {
        let mut jamendo_tracks = Vec::new();
        for tag in JAMENDO_DEFAULT_TAGS {
            jamendo_tracks.extend(
                jamendo_src
                    .fetch_popular_tracks(Some(tag), JAMENDO_PER_TAG_LIMIT)
                    .await,
            );
        }
        stats.jamendo_seeded = upsert_seed_tracks(pool, &jamendo_tracks).await;
    }

    stats
}

pub async fn upsert_seed_tracks(pool: &SqlitePool, tracks: &[SeedTrack]) -> usize {
    let mut upserted = 0usize;
    for track in tracks {
        let result = sqlx::query(
            "INSERT INTO tracks (track_key, title, artist, album, duration_ms, isrc, cover_url, source_kind, source_ref, updated_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, datetime('now')) \
             ON CONFLICT(track_key) DO UPDATE SET \
                 title = excluded.title, \
                 artist = excluded.artist, \
                 album = COALESCE(excluded.album, tracks.album), \
                 duration_ms = COALESCE(excluded.duration_ms, tracks.duration_ms), \
                 isrc = COALESCE(excluded.isrc, tracks.isrc), \
                 cover_url = COALESCE(excluded.cover_url, tracks.cover_url), \
                 source_kind = excluded.source_kind, \
                 source_ref = excluded.source_ref, \
                 updated_at = datetime('now')",
        )
        .bind(&track.track_key)
        .bind(&track.title)
        .bind(&track.artist)
        .bind(track.album.as_deref())
        .bind(track.duration_ms)
        .bind(track.isrc.as_deref())
        .bind(track.cover_url.as_deref())
        .bind(&track.source_kind)
        .bind(&track.source_ref)
        .execute(pool)
        .await;

        match result {
            Ok(_) => upserted += 1,
            Err(err) => warn!(
                track_key = %track.track_key,
                error = %err,
                "failed to upsert seeded track"
            ),
        }
    }
    upserted
}
