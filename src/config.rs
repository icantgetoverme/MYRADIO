use std::fmt;

use thiserror::Error;

const DEFAULT_BIND_ADDR: &str = "0.0.0.0:8080";
const DEFAULT_DATABASE_URL: &str = "sqlite://data/radio.db?mode=rwc";
const DEFAULT_LOCAL_MUSIC_DIR: &str = "./music";
const DEFAULT_HLS_DIR: &str = "./hls";
const DEFAULT_CACHE_DIR: &str = "./cache";
const DEFAULT_CACHE_MAX_MB: u64 = 512;
const DEFAULT_HLS_BITRATE: &str = "320k";
const DEFAULT_AUDIUS_GENRES: &[&str] = &["Hip-Hop/Rap", "Electronic", "Lo-Fi"];

#[derive(Clone, PartialEq, Eq)]
pub struct Config {
    pub bind_addr: String,
    pub database_url: String,
    pub admin_token: String,
    pub local_music_dir: String,
    pub hls_dir: String,
    pub hls_bitrate: String,
    pub cache_dir: String,
    pub cache_max_mb: u64,
    pub spotify_client_id: Option<String>,
    pub spotify_client_secret: Option<String>,
    pub spotify_redirect_uri: Option<String>,
    pub lastfm_api_key: Option<String>,
    pub acoustid_api_key: Option<String>,
    pub jamendo_client_id: Option<String>,
    pub audius_trending_enabled: bool,
    pub audius_genres: Vec<String>,
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("bind_addr", &self.bind_addr)
            .field("database_url", &self.database_url)
            .field("admin_token", &"[REDACTED]")
            .field("local_music_dir", &self.local_music_dir)
            .field("hls_dir", &self.hls_dir)
            .field("hls_bitrate", &self.hls_bitrate)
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
            .field(
                "jamendo_client_id",
                &self.jamendo_client_id.as_ref().map(|_| "[REDACTED]"),
            )
            .field("audius_trending_enabled", &self.audius_trending_enabled)
            .field("audius_genres", &self.audius_genres)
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

        let hls_bitrate = match optional_non_empty(&lookup, "HLS_BITRATE") {
            None => DEFAULT_HLS_BITRATE.to_owned(),
            Some(raw) => normalize_hls_bitrate(&raw)?,
        };

        let audius_trending_enabled = match optional_non_empty(&lookup, "AUDIUS_TRENDING_ENABLED")
        {
            None => false,
            Some(raw) => parse_bool_var("AUDIUS_TRENDING_ENABLED", &raw)?,
        };

        let audius_genres = match optional_non_empty(&lookup, "AUDIUS_GENRES") {
            None => DEFAULT_AUDIUS_GENRES
                .iter()
                .map(|g| (*g).to_owned())
                .collect(),
            Some(raw) => raw
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect(),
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
            hls_bitrate,
            cache_dir: optional_non_empty(&lookup, "CACHE_DIR")
                .unwrap_or_else(|| DEFAULT_CACHE_DIR.to_owned()),
            cache_max_mb,
            spotify_client_id: optional_non_empty(&lookup, "SPOTIFY_CLIENT_ID"),
            spotify_client_secret: optional_non_empty(&lookup, "SPOTIFY_CLIENT_SECRET"),
            spotify_redirect_uri: optional_non_empty(&lookup, "SPOTIFY_REDIRECT_URI"),
            lastfm_api_key: optional_non_empty(&lookup, "LASTFM_API_KEY"),
            acoustid_api_key: optional_non_empty(&lookup, "ACOUSTID_API_KEY"),
            jamendo_client_id: optional_non_empty(&lookup, "JAMENDO_CLIENT_ID"),
            audius_trending_enabled,
            audius_genres,
        })
    }
}

fn parse_bool_var(var: &'static str, raw: &str) -> Result<bool, ConfigError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        _ => Err(ConfigError::InvalidValue {
            var,
            value: raw.to_owned(),
            reason: "must be a boolean (true/false/1/0)".to_owned(),
        }),
    }
}

fn normalize_hls_bitrate(raw: &str) -> Result<String, ConfigError> {
    let lower = raw.trim().to_ascii_lowercase();
    let num_str = lower.strip_suffix('k').ok_or_else(|| ConfigError::InvalidValue {
        var: "HLS_BITRATE",
        value: raw.to_owned(),
        reason: "must be in <kbps>k format (e.g. 320k)".to_owned(),
    })?;
    let kbps = num_str.parse::<u32>().map_err(|err| ConfigError::InvalidValue {
        var: "HLS_BITRATE",
        value: raw.to_owned(),
        reason: err.to_string(),
    })?;
    if !(64..=512).contains(&kbps) {
        return Err(ConfigError::InvalidValue {
            var: "HLS_BITRATE",
            value: raw.to_owned(),
            reason: "must be between 64k and 512k".to_owned(),
        });
    }
    Ok(format!("{kbps}k"))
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
