pub mod discovery;
pub mod mood;
pub mod selector;

use thiserror::Error;

#[derive(Debug, Error)]
pub enum BrainError {
    #[error("database error: {0}")]
    Db(#[from] sqlx::Error),
    #[error("invalid hour {0}: must be in 0..=23")]
    InvalidHour(u8),
    #[error("no candidate tracks available")]
    NoTracksAvailable,
}

#[derive(Debug, Clone, PartialEq)]
pub struct HourlyMood {
    pub hour: u8,
    pub label: String,
    pub avg_bpm: Option<f64>,
    pub top_artists: Vec<(String, f64)>,
    pub top_tracks: Vec<(String, f64)>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AnalyzedTrack {
    pub track_key: String,
    pub bpm: Option<f64>,
    pub key_camelot: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CandidateTrack {
    pub track_key: String,
    pub title: String,
    pub artist: String,
    pub spotify_url: Option<String>,
    pub cover_url: Option<String>,
    pub isrc: Option<String>,
    pub source_kind: Option<String>,
    pub source_ref: Option<String>,
    pub mood_label: String,
    pub is_discovery: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DiscoveryCandidate {
    pub title: String,
    pub artist: String,
    pub score: f64,
    pub source: String,
}
