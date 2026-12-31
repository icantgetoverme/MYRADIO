use serde::{Deserialize, Serialize};
use sqlx::SqlitePool;

use super::{insert_listen, non_empty_trimmed, normalize_played_at, parse_spotify_track_uri, SyncError};

const SHORT_SKIP_THRESHOLD_MS: i64 = 30_000;

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ImportStats {
    pub imported: usize,
    pub skipped_non_music: usize,
    pub duplicates: usize,
}

#[derive(Debug, Deserialize)]
struct HistoryEntry {
    ts: String,
    ms_played: i64,
    master_metadata_track_name: Option<String>,
    master_metadata_album_artist_name: Option<String>,
    master_metadata_album_album_name: Option<String>,
    spotify_track_uri: Option<String>,
    reason_end: Option<String>,
    skipped: Option<bool>,
}

/// Imports a Spotify Extended Streaming History JSON array (`Streaming_History_Audio_*.json`).
///
/// Non-music entries (such as podcast episodes or rows missing track metadata/track URI) are
/// counted in `skipped_non_music`. Short skips remain valid music listens and are flagged with
/// `skipped = 1` when `skipped == true` or `ms_played < 30_000`.
pub async fn import_history_json(
    pool: &SqlitePool,
    json_bytes: &[u8],
) -> Result<ImportStats, SyncError> {
    let entries: Vec<HistoryEntry> = serde_json::from_slice(json_bytes)?;
    let mut stats = ImportStats::default();
    let mut tx = pool.begin().await?;

    for entry in entries {
        let Some(title) = non_empty_trimmed(entry.master_metadata_track_name.as_deref()) else {
            stats.skipped_non_music += 1;
            continue;
        };
        let Some(artist) = non_empty_trimmed(entry.master_metadata_album_artist_name.as_deref())
        else {
            stats.skipped_non_music += 1;
            continue;
        };
        let Some((track_key, spotify_url)) = entry
            .spotify_track_uri
            .as_deref()
            .and_then(parse_spotify_track_uri)
        else {
            stats.skipped_non_music += 1;
            continue;
        };

        let played_at = normalize_played_at(&entry.ts)?;
        let album = non_empty_trimmed(entry.master_metadata_album_album_name.as_deref());
        let reason_end = non_empty_trimmed(entry.reason_end.as_deref());
        let skipped = i64::from(entry.skipped == Some(true) || entry.ms_played < SHORT_SKIP_THRESHOLD_MS);

        if insert_listen(&mut tx, &played_at, &track_key, entry.ms_played, reason_end, skipped)
            .await?
        {
            stats.imported += 1;
        } else {
            stats.duplicates += 1;
        }

        // Preserve any existing richer metadata (source_kind, source_ref, cover_url, isrc, duration_ms).
        sqlx::query(
            "INSERT INTO tracks (track_key, title, artist, album, spotify_uri, spotify_url, updated_at) \
             VALUES (?, ?, ?, ?, ?, ?, datetime('now')) \
             ON CONFLICT(track_key) DO UPDATE SET \
                 title = CASE WHEN tracks.title = '' THEN excluded.title ELSE tracks.title END, \
                 artist = CASE WHEN tracks.artist = '' THEN excluded.artist ELSE tracks.artist END, \
                 album = COALESCE(tracks.album, excluded.album), \
                 spotify_uri = COALESCE(tracks.spotify_uri, excluded.spotify_uri), \
                 spotify_url = COALESCE(tracks.spotify_url, excluded.spotify_url), \
                 updated_at = datetime('now') \
             WHERE (tracks.title = '' AND excluded.title != '') \
                OR (tracks.artist = '' AND excluded.artist != '') \
                OR (tracks.album IS NULL AND excluded.album IS NOT NULL) \
                OR (tracks.spotify_uri IS NULL AND excluded.spotify_uri IS NOT NULL) \
                OR (tracks.spotify_url IS NULL AND excluded.spotify_url IS NOT NULL)",
        )
        .bind(&track_key)
        .bind(title)
        .bind(artist)
        .bind(album)
        .bind(&track_key)
        .bind(&spotify_url)
        .execute(&mut *tx)
        .await?;
    }

    tx.commit().await?;
    Ok(stats)
}
