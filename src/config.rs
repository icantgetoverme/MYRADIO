use std::fmt;

use thiserror::Error;

const DEFAULT_BIND_ADDR: &str = "0.0.0.0:8080";
const DEFAULT_DATABASE_URL: &str = "sqlite://data/radio.db?mode=rwc";
const DEFAULT_LOCAL_MUSIC_DIR: &str = "./music";
const DEFAULT_HLS_DIR: &str = "./hls";
const DEFAULT_CACHE_DIR: &str = "./cache";
const DEFAULT_CACHE_MAX_MB: u64 = 512;

#[derive(Clone, PartialEq, Eq)]
pub struct Config {
    pub bind_addr: String,
    pub database_url: String,
    pub admin_token: String,
    pub local_music_dir: String,
    pub hls_dir: String,
    pub cache_dir: String,
    pub cache_max_mb: u64,
    pub spotify_client_id: Option<String>,
    pub spotify_client_secret: Option<String>,
    pub spotify_redirect_uri: Option<String>,
    pub lastfm_api_key: Option<String>,
    pub acoustid_api_key: Option<String>,
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("bind_addr", &self.bind_addr)
            .field("database_url", &self.database_url)
            .field("admin_token", &"[REDACTED]")
            .field("local_music_dir", &self.local_music_dir)
            .field("hls_dir", &self.hls_dir)
            .field("cache_dir", &self.cache_dir)
            .field("cache_max_mb", &self.cache_max_mb)
            .field("spotify_client_id", &self.spotify_client_id)
            .field(
                "spotify_client_secret",
                &self.spotify_client_secret.as_ref().map(|_| "[REDACTED]"),
            )
            .field("spotify_redirect_uri", &self.spotify_redirect_uri)
            .field(
                "lastfm_api_key",
                &self.lastfm_api_key.as_ref().map(|_| "[REDACTED]"),
            )
            .field(
                "acoustid_api_key",
                &self.acoustid_api_key.as_ref().map(|_| "[REDACTED]"),
            )
            .finish()
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ConfigError {
    #[error("missing required environment variable {0}")]
    MissingVar(&'static str),
    #[error("environment variable {0} must not be empty")]
    EmptyVar(&'static str),
    #[error("invalid value {value:?} for environment variable {var}: {reason}")]
    InvalidValue {
        var: &'static str,
        value: String,
        reason: String,
    },
}

impl Config {
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    pub fn from_lookup<F>(lookup: F) -> Result<Self, ConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let admin_token = match lookup("ADMIN_TOKEN") {
            None => return Err(ConfigError::MissingVar("ADMIN_TOKEN")),
            Some(value) => {
                let trimmed = value.trim();
                if trimmed.is_empty() {
                    return Err(ConfigError::EmptyVar("ADMIN_TOKEN"));
                }
                trimmed.to_owned()
            }
        };

        let cache_max_mb = match optional_non_empty(&lookup, "CACHE_MAX_MB") {
            None => DEFAULT_CACHE_MAX_MB,
            Some(raw) => raw.parse::<u64>().map_err(|err| ConfigError::InvalidValue {
                var: "CACHE_MAX_MB",
                value: raw,
                reason: err.to_string(),
            })?,
        };

        Ok(Self {
            bind_addr: optional_non_empty(&lookup, "BIND_ADDR")
                .unwrap_or_else(|| DEFAULT_BIND_ADDR.to_owned()),
            database_url: optional_non_empty(&lookup, "DATABASE_URL")
                .unwrap_or_else(|| DEFAULT_DATABASE_URL.to_owned()),
            admin_token,
            local_music_dir: optional_non_empty(&lookup, "LOCAL_MUSIC_DIR")
                .unwrap_or_else(|| DEFAULT_LOCAL_MUSIC_DIR.to_owned()),
            hls_dir: optional_non_empty(&lookup, "HLS_DIR")
                .unwrap_or_else(|| DEFAULT_HLS_DIR.to_owned()),
            cache_dir: optional_non_empty(&lookup, "CACHE_DIR")
                .unwrap_or_else(|| DEFAULT_CACHE_DIR.to_owned()),
            cache_max_mb,
            spotify_client_id: optional_non_empty(&lookup, "SPOTIFY_CLIENT_ID"),
            spotify_client_secret: optional_non_empty(&lookup, "SPOTIFY_CLIENT_SECRET"),
            spotify_redirect_uri: optional_non_empty(&lookup, "SPOTIFY_REDIRECT_URI"),
            lastfm_api_key: optional_non_empty(&lookup, "LASTFM_API_KEY"),
            acoustid_api_key: optional_non_empty(&lookup, "ACOUSTID_API_KEY"),
        })
    }
}

fn optional_non_empty<F>(lookup: &F, key: &str) -> Option<String>
where
    F: Fn(&str) -> Option<String>,
{
    lookup(key).and_then(|value| {
        let trimmed = value.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_owned())
        }
    })
}
