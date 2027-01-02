use std::fs::{self, File};
use std::path::{Path, PathBuf};

use async_trait::async_trait;
use symphonia::core::formats::FormatOptions;
use symphonia::core::io::MediaSourceStream;
use symphonia::core::meta::{MetadataOptions, StandardTagKey, Tag};
use symphonia::core::probe::Hint;
use tracing::{debug, warn};

use crate::radio_brain::CandidateTrack;

use super::catalog::SeedTrack;
use super::{normalize_isrc, normalize_text, AudioSource, ResolvedAudio, SourceError};

const SUPPORTED_EXTENSIONS: &[&str] = &["flac", "mp3", "ogg", "m4a", "wav"];

#[derive(Debug, Clone)]
pub struct LocalLibrarySource {
    dir: PathBuf,
}

#[derive(Debug, Default)]
struct ExtractedMetadata {
    title: Option<String>,
    artist: Option<String>,
    album_artist: Option<String>,
    isrc: Option<String>,
}

#[derive(Debug)]
struct ScannedFile {
    path: PathBuf,
    title: String,
    artist: Option<String>,
    isrc: Option<String>,
}

impl LocalLibrarySource {
    pub fn new(dir: PathBuf) -> Self {
        Self { dir }
    }
}

/// Scans `dir` recursively for supported audio files and returns catalog seed entries.
pub fn scan_local_library(dir: &Path) -> Vec<SeedTrack> {
    if !dir.exists() || !dir.is_dir() {
        return Vec::new();
    }

    let mut files = Vec::new();
    collect_audio_files(dir, &mut files);
    files.sort();

    let mut out = Vec::new();
    for path in files {
        let Some(scanned) = read_audio_metadata(&path) else {
            continue;
        };
        let source_ref = scanned.path.to_string_lossy().into_owned();
        let track_key = format!("local:{:016x}", fnv1a_64(source_ref.as_bytes()));
        let title = if scanned.title.trim().is_empty() {
            "Unknown Title".to_owned()
        } else {
            scanned.title
        };
        let artist = scanned
            .artist
            .filter(|a| !a.trim().is_empty())
            .unwrap_or_else(|| "Unknown Artist".to_owned());

        out.push(SeedTrack {
            track_key,
            title,
            artist,
            album: None,
            duration_ms: None,
            isrc: scanned.isrc,
            cover_url: None,
            source_kind: "local".to_owned(),
            source_ref,
        });
    }

    out
}

#[async_trait]
impl AudioSource for LocalLibrarySource {
    async fn find(&self, candidate: &CandidateTrack) -> Result<Option<ResolvedAudio>, SourceError> {
        let dir = self.dir.clone();
        let candidate = candidate.clone();
        tokio::task::spawn_blocking(move || find_in_directory(&dir, &candidate))
            .await
            .map_err(|err| SourceError::Io(std::io::Error::other(err)))?
    }
}

fn find_in_directory(
    dir: &Path,
    candidate: &CandidateTrack,
) -> Result<Option<ResolvedAudio>, SourceError> {
    if !dir.exists() || !dir.is_dir() {
        debug!(dir = %dir.display(), "local music directory missing or not a directory");
        return Ok(None);
    }

    if candidate.source_kind.as_deref() == Some("local") {
        if let Some(source_ref) = candidate.source_ref.as_deref() {
            if let Some(direct) = resolve_direct_local_path(dir, source_ref, candidate) {
                return Ok(Some(direct));
            }
        }
    }

    let mut files = Vec::new();
    collect_audio_files(dir, &mut files);
    files.sort();

    let target_title = normalize_text(&candidate.title);
    let target_artist = normalize_text(&candidate.artist);
    let target_isrc = candidate
        .isrc
        .as_deref()
        .map(normalize_isrc)
        .filter(|s| !s.is_empty());

    let mut best_rank: u8 = 0;
    let mut best_match: Option<ScannedFile> = None;

    for path in files {
        let Some(scanned) = read_audio_metadata(&path) else {
            continue;
        };

        let rank = match_rank(&scanned, &target_title, &target_artist, target_isrc.as_deref());
        if rank > best_rank {
            best_rank = rank;
            best_match = Some(scanned);
            if best_rank == 3 {
                break;
            }
        }
    }

    Ok(best_match.map(|file| ResolvedAudio {
        source_ref: file.path.to_string_lossy().into_owned(),
        path: file.path,
        title: if file.title.is_empty() {
            candidate.title.clone()
        } else {
            file.title
        },
        artist: file.artist.unwrap_or_else(|| candidate.artist.clone()),
        source_kind: "local".to_owned(),
        isrc: file.isrc.or_else(|| candidate.isrc.clone()),
        spotify_url: candidate.spotify_url.clone(),
        cover_url: candidate.cover_url.clone(),
        external_url: None,
    }))
}

fn collect_audio_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(err) => {
            warn!(dir = %dir.display(), error = %err, "failed to read local music directory");
            return;
        }
    };

    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(err) => {
                warn!(dir = %dir.display(), error = %err, "failed to read directory entry");
                continue;
            }
        };

        let file_type = match entry.file_type() {
            Ok(ft) => ft,
            Err(err) => {
                warn!(path = %entry.path().display(), error = %err, "failed to inspect file type");
                continue;
            }
        };

        let path = entry.path();
        if file_type.is_dir() {
            collect_audio_files(&path, out);
        } else if file_type.is_file() && is_supported_audio_ext(&path) {
            out.push(path);
        } else if file_type.is_symlink() && is_supported_audio_ext(&path) {
            // Allow symlinked audio files while never recursing into symlinked directories.
            if fs::metadata(&path).is_ok_and(|meta| meta.is_file()) {
                out.push(path);
            }
        }
    }
}

fn is_supported_audio_ext(path: &Path) -> bool {
    path.extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| {
            SUPPORTED_EXTENSIONS
                .iter()
                .any(|supported| ext.eq_ignore_ascii_case(supported))
        })
}

fn read_audio_metadata(path: &Path) -> Option<ScannedFile> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(err) => {
            warn!(path = %path.display(), error = %err, "skipping unreadable local audio file");
            return None;
        }
    };

    let mss = MediaSourceStream::new(Box::new(file), Default::default());
    let mut hint = Hint::new();
    if let Some(ext) = path.extension().and_then(|e| e.to_str()) {
        hint.with_extension(ext);
    }

    let mut probed = match symphonia::default::get_probe().format(
        &hint,
        mss,
        &FormatOptions::default(),
        &MetadataOptions::default(),
    ) {
        Ok(probed) => probed,
        Err(err) => {
            warn!(path = %path.display(), error = %err, "skipping corrupt or unsupported local audio file");
            return None;
        }
    };

    let mut extracted = ExtractedMetadata::default();
    if let Some(mut metadata) = probed.metadata.get() {
        if let Some(rev) = metadata.skip_to_latest() {
            apply_tags(rev.tags(), &mut extracted);
        }
    }
    let mut format_metadata = probed.format.metadata();
    if let Some(rev) = format_metadata.skip_to_latest() {
        apply_tags(rev.tags(), &mut extracted);
    }

    let (fallback_artist, fallback_title) = parse_filename_metadata(path);
    let artist = extracted
        .artist
        .or(extracted.album_artist)
        .or(fallback_artist);
    let title = extracted.title.unwrap_or(fallback_title);

    Some(ScannedFile {
        path: path.to_path_buf(),
        title,
        artist,
        isrc: extracted.isrc,
    })
}

fn apply_tags(tags: &[Tag], out: &mut ExtractedMetadata) {
    for tag in tags {
        let raw_value = tag.value.to_string();
        let trimmed = raw_value.trim();
        if trimmed.is_empty() {
            continue;
        }

        match tag.std_key {
            Some(StandardTagKey::TrackTitle) => {
                out.title.get_or_insert_with(|| trimmed.to_owned());
            }
            Some(StandardTagKey::Artist) => {
                out.artist.get_or_insert_with(|| trimmed.to_owned());
            }
            Some(StandardTagKey::AlbumArtist) => {
                out.album_artist.get_or_insert_with(|| trimmed.to_owned());
            }
            Some(StandardTagKey::IdentIsrc) => {
                out.isrc.get_or_insert_with(|| trimmed.to_owned());
            }
            _ => {
                let key = tag.key.trim().to_ascii_uppercase();
                match key.as_str() {
                    "TITLE" | "TIT2" | "©NAM" => {
                        out.title.get_or_insert_with(|| trimmed.to_owned());
                    }
                    "ARTIST" | "TPE1" | "©ART" => {
                        out.artist.get_or_insert_with(|| trimmed.to_owned());
                    }
                    "ISRC" | "TSRC" => {
                        out.isrc.get_or_insert_with(|| trimmed.to_owned());
                    }
                    _ => {}
                }
            }
        }
    }
}

fn parse_filename_metadata(path: &Path) -> (Option<String>, String) {
    let stem = path
        .file_stem()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_default();
    if let Some((artist, title)) = stem.split_once(" - ") {
        let artist = artist.trim();
        let title = title.trim();
        if !artist.is_empty() && !title.is_empty() {
            return (Some(artist.to_owned()), title.to_owned());
        }
    }
    (None, stem.trim().to_owned())
}

fn match_rank(
    scanned: &ScannedFile,
    target_title: &str,
    target_artist: &str,
    target_isrc: Option<&str>,
) -> u8 {
    if let (Some(target), Some(file_isrc)) = (target_isrc, scanned.isrc.as_deref()) {
        let normalized_file = normalize_isrc(file_isrc);
        if !normalized_file.is_empty() && normalized_file == target {
            return 3;
        }
    }

    let file_title = normalize_text(&scanned.title);
    if target_title.is_empty() || file_title != target_title {
        return 0;
    }

    match scanned.artist.as_deref().map(normalize_text) {
        Some(ref file_artist) if !file_artist.is_empty() => {
            if !target_artist.is_empty() && file_artist == target_artist {
                2
            } else {
                0
            }
        }
        _ => 1,
    }
}

fn resolve_direct_local_path(
    dir: &Path,
    source_ref: &str,
    candidate: &CandidateTrack,
) -> Option<ResolvedAudio> {
    let base = fs::canonicalize(dir).ok()?;
    let target = fs::canonicalize(Path::new(source_ref)).ok()?;
    if !target.starts_with(&base) || !target.is_file() || !is_supported_audio_ext(&target) {
        return None;
    }

    let scanned = read_audio_metadata(&target)?;
    Some(ResolvedAudio {
        source_ref: target.to_string_lossy().into_owned(),
        path: target,
        title: if scanned.title.is_empty() {
            candidate.title.clone()
        } else {
            scanned.title
        },
        artist: scanned.artist.unwrap_or_else(|| candidate.artist.clone()),
        source_kind: "local".to_owned(),
        isrc: scanned.isrc.or_else(|| candidate.isrc.clone()),
        spotify_url: candidate.spotify_url.clone(),
        cover_url: candidate.cover_url.clone(),
        external_url: None,
    })
}

fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}
