pub mod audius;
pub mod catalog;
pub mod identity;
pub mod jamendo;
pub mod local;

use std::path::PathBuf;

use async_trait::async_trait;
use thiserror::Error;

use crate::radio_brain::CandidateTrack;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedAudio {
    pub path: PathBuf,
    pub title: String,
    pub artist: String,
    pub source_kind: String,
    pub source_ref: String,
    pub isrc: Option<String>,
    pub spotify_url: Option<String>,
    pub cover_url: Option<String>,
    pub external_url: Option<String>,
}

#[derive(Debug, Error)]
pub enum SourceError {
    #[error("http error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid audio source identifier: {0}")]
    InvalidId(String),
    #[error("unexpected response: {0}")]
    UnexpectedResponse(String),
}

#[async_trait]
pub trait AudioSource: Send + Sync {
    async fn find(&self, candidate: &CandidateTrack) -> Result<Option<ResolvedAudio>, SourceError>;
}

pub(crate) fn normalize_text(value: &str) -> String {
    value
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

pub(crate) fn normalize_isrc(value: &str) -> String {
    value
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .map(|c| c.to_ascii_uppercase())
        .collect()
}
