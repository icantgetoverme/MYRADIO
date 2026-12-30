CREATE TABLE IF NOT EXISTS listens (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    played_at TEXT NOT NULL,
    track_key TEXT NOT NULL,
    ms_played INTEGER NOT NULL,
    reason_end TEXT,
    skipped INTEGER NOT NULL DEFAULT 0,
    UNIQUE(played_at, track_key)
);

CREATE TABLE IF NOT EXISTS tracks (
    track_key TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    artist TEXT NOT NULL,
    album TEXT,
    duration_ms INTEGER,
    isrc TEXT,
    spotify_uri TEXT,
    spotify_url TEXT,
    cover_url TEXT,
    source_kind TEXT,
    source_ref TEXT,
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS audio_analysis (
    track_key TEXT PRIMARY KEY,
    bpm REAL,
    key_camelot TEXT,
    downbeat_offset_secs REAL,
    duration_secs REAL NOT NULL,
    best_exit_bar_start REAL,
    best_exit_bar_end REAL,
    intro_lufs REAL,
    global_lufs REAL,
    analyzed_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS play_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    track_key TEXT NOT NULL,
    played_at TEXT NOT NULL,
    mood TEXT,
    source_kind TEXT
);

CREATE TABLE IF NOT EXISTS oauth_tokens (
    provider TEXT PRIMARY KEY,
    access_token TEXT NOT NULL,
    refresh_token TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);
