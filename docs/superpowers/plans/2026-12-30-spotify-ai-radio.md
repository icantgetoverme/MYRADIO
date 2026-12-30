# Radio Spotify Personnalisée en Rust — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a 24/7 Rust online radio server that learns the owner's 365-day Spotify listening habits by hour of day, resolves audio from pluggable legal sources (local library + Audius), mixes tracks with DJ-grade transitions (best-bar loop, BPM ramp via Rubber Band, bass swap, intro-LUFS overlay/crossfade, Camelot harmony, soft-limiter), streams continuous HLS behind Cloudflare, and serves a public web player with an **Open in Spotify** button.

**Architecture:** Single Cargo workspace (`axum` + `tokio` + `sqlx`/SQLite) split into focused library crates/modules: `spotify_sync` (JSON import + OAuth polling), `radio_brain` (hourly mood profiles, discovery via ListenBrainz/Last.fm, Camelot-aware track selector), `audio_sources` (`trait AudioSource`, local library + Audius REST + MusicBrainz/Odesli/Chromaprint identity resolution), `audio_engine` (analysis, beatgrid/bar selector, transition mixer, DJ voice ducking slot, HLS encoder), and `web_server` (public HLS + SSE metadata + static UI + bearer-protected admin routes). Compiled off-box (local/CI) and deployed to a GCP `e2-micro` VM (with 2 GB swap) behind Cloudflare.

**Tech Stack:** Rust (stable, Edition 2021+), `axum`, `tokio`, `sqlx` (SQLite), `reqwest`, `serde`/`serde_json`, `symphonia`, `tower-http`, `ffmpeg` CLI, `rubberband` CLI, `fpcalc` (optional Chromaprint), vanilla HTML/CSS/JS + `hls.js` for the web player.

**Spec:** [2026-12-30-spotify-ai-radio-design.md](file:///home/antigravity/docs/superpowers/specs/2026-12-30-spotify-ai-radio-design.md)

## Global Constraints

- **No Spotify Web Playback SDK** and no calls to deprecated Spotify endpoints (`/audio-features`, `/audio-analysis`, `/recommendations`, `preview_url`).
- **No unauthorized ripping/scraping** (no `monochrome.st`, Telegram bots, web rippers, or torrents).
- **Public listener access:** anyone can listen to the live HLS stream and click **Open in Spotify** without logging in; only the owner's Spotify account connects via OAuth (admin-protected).
- **Admin routes** (JSON history import, Spotify OAuth setup, manual mood/library reload) require `Authorization: Bearer <ADMIN_TOKEN>` from env.
- **Target runtime:** GCP Compute Engine `e2-micro` (1 GB RAM + 2 GB swap) with off-box compilation; keep memory footprint small (lookahead queue of 2–3 tracks, temp file cleanup).
- **No Python/Node runtime** required on the production server.

## Review Focus

1. **Corrupted or partial Spotify JSON exports** (missing `spotify_track_uri`, podcast episodes where `master_metadata_track_name` is `null`, duplicate timestamps on re-import) → importer skips non-music rows cleanly and deduplicates idempotently via `(played_at, track_key)`.
2. **Track shorter than 32 seconds or pure silence / fade-out ending** → best-bar selector falls back gracefully to a safe crossfade window without panicking or indexing out of bounds.
3. **BPM delta > 10% (or zero/undetected BPM)** → mixer skips `rubberband` time-stretching and triggers the echo-out / HPF + hard drop fallback.
4. **External API failure / offline Audius / missing Odesli link** → track fetcher falls back to the next candidate in `radio_brain` (never stalls the HLS stream); UI hides or disables **Open in Spotify** cleanly when no Spotify URL is resolved yet.
5. **Disk/RAM pressure on `e2-micro`** → HLS segment cleaner retains only the last ~15 segments, and the downloaded Audius cache enforces a configurable max size (LRU eviction).

---

### File Structure

```
Cargo.toml
.env.example
Dockerfile
src/
  main.rs                    # App bootstrap, config, spawns background tasks & axum server
  config.rs                  # Env-based configuration (ADMIN_TOKEN, DB_PATH, LOCAL_MUSIC_DIR, etc.)
  db.rs                      # SQLite pool init + migrations runner
  spotify_sync/
    mod.rs
    importer.rs              # Parses Extended Streaming History JSON & deduplicates into SQLite
    poller.rs                # OAuth2 refresh + periodic /me/player/recently-played polling
  radio_brain/
    mod.rs
    mood.rs                  # Builds 24-hour mood/artist/skip profiles from rolling 365d listens
    discovery.rs             # ListenBrainz / Last.fm similar artists & tracks (optional API keys)
    selector.rs              # Next-track picker (70/30 favs/discovery, Camelot compatibility, anti-repeat)
  audio_sources/
    mod.rs                   # trait AudioSource + CandidateTrack + ResolvedTrack
    local.rs                 # LocalLibrarySource (scans FLAC/MP3/OGG/M4A tags)
    audius.rs                # AudiusSource (REST search + stream download to bounded cache)
    identity.rs              # MusicBrainz + Odesli (+ optional fpcalc/AcoustID) -> Spotify URL
  audio_engine/
    mod.rs
    analyzer.rs              # PCM decode, BPM/beatgrid, vocal-band energy, Camelot key, EBU R128 LUFS
    transition.rs            # 6 DJ rules: best-bar loop, phasing, ±10% stretch/HPF, intro LUFS overlay, bass swap, limiter
    dj_slot.rs               # Optional voice clip mixer with music ducking (v2 hook)
    hls_broadcaster.rs       # Lookahead queue (2-3 tracks) -> ffmpeg HLS output + segment pruning
  web_server/
    mod.rs
    routes.rs                # /stream/*, /api/now-playing, /api/events (SSE), /admin/* (Bearer auth)
web/
  index.html                 # Minimalist public radio player + Open in Spotify button
  app.js                     # hls.js player + SSE live metadata updates
  style.css
migrations/
  001_init.sql               # listens, tracks, audio_analysis, play_history, oauth_tokens
```

---

### Task 1: Project Scaffold, Config & SQLite Schema

**Files:**
- Create: `Cargo.toml`, `.env.example`, `migrations/001_init.sql`, `src/config.rs`, `src/db.rs`, `src/main.rs`
- Test: `tests/db_test.rs`

**Interfaces:**
- Produces:
  - `Config::from_env() -> Result<Config, ConfigError>` with `bind_addr`, `database_url`, `admin_token`, `local_music_dir`, `hls_dir`, `cache_dir`, `cache_max_mb`, `spotify_client_id`, `spotify_client_secret`, `spotify_redirect_uri`, `lastfm_api_key`, `acoustid_api_key`.
  - `db::init_pool(database_url: &str) -> Result<SqlitePool, sqlx::Error>` running `migrations/001_init.sql`.

- [ ] **Step 1: Write failing test in `tests/db_test.rs`**
  - Verify `db::init_pool("sqlite::memory:")` creates tables `listens`, `tracks`, `audio_analysis`, `play_history`, and `oauth_tokens`.
- [ ] **Step 2: Run test to verify it fails**
  - Run: `cargo test --test db_test` (expected: compile fail before scaffold exists).
- [ ] **Step 3: Create `Cargo.toml`, `migrations/001_init.sql`, `src/config.rs`, `src/db.rs`, `.env.example`, and minimal `src/main.rs`**
  - `listens` enforces `UNIQUE(played_at, track_key)` for idempotent re-imports.
  - `tracks` holds `track_key`, `title`, `artist`, `isrc`, `spotify_url`, `source_kind`, `source_ref`.
  - `audio_analysis` holds `bpm`, `key_camelot`, `duration_secs`, `best_exit_bar_start`, `best_exit_bar_end`, `intro_lufs`, `global_lufs`.
- [ ] **Step 4: Run test to verify it passes**
  - Run: `cargo test --test db_test` → PASS.
- [ ] **Step 5: Commit**
  - `git add . && git commit -m "feat: scaffold Rust project, config, and SQLite schema"`

---

### Task 2: Spotify 365-Day History Importer & Live Poller (`spotify_sync`)

**Files:**
- Create: `src/spotify_sync/mod.rs`, `src/spotify_sync/importer.rs`, `src/spotify_sync/poller.rs`
- Test: `tests/spotify_sync_test.rs`

**Interfaces:**
- Produces:
  - `importer::import_history_json(pool: &SqlitePool, json_bytes: &[u8]) -> Result<ImportStats, SyncError>`
  - `poller::spawn_poller(pool: SqlitePool, config: Config)` (polls `GET /v1/me/player/recently-played?limit=50` every 5 min when owner OAuth token is present, refreshing automatically).

- [ ] **Step 1: Write failing tests in `tests/spotify_sync_test.rs`**
  - Sample Spotify `Streaming_History_Audio` JSON containing: 2 valid music plays, 1 podcast episode (`master_metadata_track_name: null`), 1 short skip (`ms_played: 3500`), and 1 duplicate timestamp row.
  - Assert `imported == 3`, `skipped_non_music == 1`, and re-importing the same JSON yields `imported == 0`.
- [ ] **Step 2: Run test to verify it fails**
  - Run: `cargo test --test spotify_sync_test` → FAIL.
- [ ] **Step 3: Implement `importer.rs` and `poller.rs`**
  - Deduplicate using `INSERT OR IGNORE` on `(played_at, track_key)`.
  - Store `spotify_url` directly from `spotify_track_uri` (`spotify:track:<id>` → `https://open.spotify.com/track/<id>`).
- [ ] **Step 4: Run test to verify it passes**
  - Run: `cargo test --test spotify_sync_test` → PASS.
- [ ] **Step 5: Commit**
  - `git add src/spotify_sync tests/spotify_sync_test.rs && git commit -m "feat: add Spotify 365d JSON importer and OAuth poller"`

---

### Task 3: Hourly Mood Engine & Track Selector (`radio_brain`)

**Files:**
- Create: `src/radio_brain/mod.rs`, `src/radio_brain/mood.rs`, `src/radio_brain/discovery.rs`, `src/radio_brain/selector.rs`
- Test: `tests/radio_brain_test.rs`

**Interfaces:**
- Produces:
  - `mood::build_hourly_profile(pool: &SqlitePool, hour: u8) -> Result<HourlyMood, BrainError>` (filters rolling last 365 days, scores artists/tracks by play count minus skip penalty).
  - `selector::select_next_track(pool: &SqlitePool, hour: u8, last_track: Option<&AnalyzedTrack>) -> Result<CandidateTrack, BrainError>` (70/30 favs/discovery ratio, avoids last 25 played tracks, boosts Camelot-compatible keys ±1 / same key).
  - `discovery::fetch_similar_tracks(artist: &str, title: &str, lastfm_key: Option<&str>) -> Vec<DiscoveryCandidate>` (ListenBrainz / Last.fm).

- [ ] **Step 1: Write failing tests in `tests/radio_brain_test.rs`**
  - Seed morning (08:00) chill plays and night (23:00) energetic plays; assert `build_hourly_profile(8)` ranks morning artists first and `selector` picks a Camelot-compatible track while avoiding recently played IDs.
- [ ] **Step 2: Run test to verify it fails**
  - Run: `cargo test --test radio_brain_test` → FAIL.
- [ ] **Step 3: Implement `mood.rs`, `discovery.rs`, and `selector.rs`**
- [ ] **Step 4: Run test to verify it passes**
  - Run: `cargo test --test radio_brain_test` → PASS.
- [ ] **Step 5: Commit**
  - `git add src/radio_brain tests/radio_brain_test.rs && git commit -m "feat: add hourly mood profiling and Camelot-aware selector"`

---

### Task 4: Pluggable Audio Sources & Identity Resolution (`audio_sources`)

**Files:**
- Create: `src/audio_sources/mod.rs`, `src/audio_sources/local.rs`, `src/audio_sources/audius.rs`, `src/audio_sources/identity.rs`
- Test: `tests/audio_sources_test.rs`

**Interfaces:**
- Produces:
  - `#[async_trait] pub trait AudioSource: Send + Sync { async fn find(&self, candidate: &CandidateTrack) -> Result<Option<ResolvedAudio>, SourceError>; }`
  - `LocalLibrarySource::new(dir: PathBuf)` (scans FLAC/MP3/OGG/M4A metadata).
  - `AudiusSource::new(cache_dir: PathBuf, max_bytes: u64)` (queries Audius REST API, downloads audio to LRU-bounded temp cache).
  - `identity::resolve_spotify_url(track: &ResolvedAudio, acoustid_key: Option<&str>) -> Result<Option<String>, IdentityError>` (MusicBrainz ISRC → Odesli `song.link` API → optional `fpcalc` fallback).

- [ ] **Step 1: Write failing tests in `tests/audio_sources_test.rs`**
  - Test `LocalLibrarySource` matching on a temp directory with dummy tagged files, LRU eviction when `cache_dir` exceeds `max_bytes`, and graceful `None` return when Odesli returns 404.
- [ ] **Step 2: Run test to verify it fails**
  - Run: `cargo test --test audio_sources_test` → FAIL.
- [ ] **Step 3: Implement `mod.rs`, `local.rs`, `audius.rs`, and `identity.rs`**
- [ ] **Step 4: Run test to verify it passes**
  - Run: `cargo test --test audio_sources_test` → PASS.
- [ ] **Step 5: Commit**
  - `git add src/audio_sources tests/audio_sources_test.rs && git commit -m "feat: add pluggable local/Audius sources and Spotify URL resolver"`

---

### Task 5: Audio Analyzer & 6-Rule DJ Mixing Engine (`audio_engine`)

**Files:**
- Create: `src/audio_engine/mod.rs`, `src/audio_engine/analyzer.rs`, `src/audio_engine/transition.rs`, `src/audio_engine/dj_slot.rs`
- Test: `tests/audio_engine_test.rs`

**Interfaces:**
- Produces:
  - `analyzer::analyze_pcm(path: &Path) -> Result<AudioAnalysis, EngineError>` (BPM, downbeat offset, Camelot key, `intro_lufs` over first 8 bars, `global_lufs`, `best_exit_bar` scored in last 16–32 s for steady rhythm + low 300 Hz–3 kHz vocal energy).
  - `transition::render_transition(a: &TrackBuffer, b: &TrackBuffer, dj_clip: Option<&[f32]>) -> Result<TransitionPlan, EngineError>`:
    1. Best-bar loop on **A** (falls back safely if track < 32 s).
    2. Phrase-aligned entry on a 4/8-bar downbeat.
    3. `rubberband` BPM ramp when `|bpm_b - bpm_a| / bpm_a <= 0.10` (or half/double-time); echo-out + HPF + hard drop otherwise.
    4. Intro LUFS rule: if `b.intro_lufs < b.global_lufs - 8.0` dB, launch **B** immediately over **A**'s loop and fade out **A**'s loop after a few bars; else standard crossfade.
    5. Bass swap EQ (< ~200 Hz cut on **A** when **B**'s kick enters).
    6. Soft-limiter on master bus + optional `dj_slot` ducking hook.

- [ ] **Step 1: Write failing tests in `tests/audio_engine_test.rs`**
  - Synthesize deterministic sine/click PCM buffers covering: normal BPM match (120→126 BPM), large BPM gap (85→135 BPM triggers HPF/drop), quiet intro on B (triggers overlay instead of fade-in), short 10 s track (no panic), and soft-limiter peak <= 0.99.
- [ ] **Step 2: Run test to verify it fails**
  - Run: `cargo test --test audio_engine_test` → FAIL.
- [ ] **Step 3: Implement `analyzer.rs`, `transition.rs`, and `dj_slot.rs`**
- [ ] **Step 4: Run test to verify it passes**
  - Run: `cargo test --test audio_engine_test` → PASS.
- [ ] **Step 5: Commit**
  - `git add src/audio_engine tests/audio_engine_test.rs && git commit -m "feat: implement audio analyzer and 6-rule DJ mixing engine"`

---

### Task 6: Continuous HLS Broadcaster & Lookahead Queue

**Files:**
- Create: `src/audio_engine/hls_broadcaster.rs`
- Test: `tests/hls_test.rs`

**Interfaces:**
- Produces:
  - `hls_broadcaster::spawn_broadcaster(state: AppState)` maintaining a 2–3 track lookahead queue, feeding mixed PCM into `ffmpeg` to emit `index.m3u8` + 2–4 s AAC segments, pruning to the last 15 segments, and broadcasting `NowPlayingEvent` via `tokio::sync::broadcast`.
  - Skips cleanly to the next candidate if any source fetch fails.

- [ ] **Step 1: Write failing test in `tests/hls_test.rs`**
  - Test segment pruning keeps <= 15 segments and `NowPlayingEvent` fires with updated metadata when transitioning tracks.
- [ ] **Step 2: Run test to verify it fails**
  - Run: `cargo test --test hls_test` → FAIL.
- [ ] **Step 3: Implement `hls_broadcaster.rs`**
- [ ] **Step 4: Run test to verify it passes**
  - Run: `cargo test --test hls_test` → PASS.
- [ ] **Step 5: Commit**
  - `git add src/audio_engine/hls_broadcaster.rs tests/hls_test.rs && git commit -m "feat: add continuous HLS broadcaster with lookahead queue"`

---

### Task 7: Web Server, Public Player UI & Admin Endpoints

**Files:**
- Create: `src/web_server/mod.rs`, `src/web_server/routes.rs`, `web/index.html`, `web/app.js`, `web/style.css`
- Modify: `src/main.rs`
- Test: `tests/web_server_test.rs`

**Interfaces:**
- Routes:
  - `GET /` → static player UI (`web/`).
  - `GET /stream/index.m3u8` & `GET /stream/:seg` → HLS files with `Cache-Control` tuned for Cloudflare edge caching.
  - `GET /api/now-playing` → current track JSON (`title`, `artist`, `mood`, `bpm`, `key_camelot`, `spotify_url`, `cover_url`).
  - `GET /api/events` → SSE live metadata stream.
  - `POST /admin/import-history` (Bearer auth) → accepts Spotify JSON export.
  - `GET /admin/spotify/login` & `GET /admin/spotify/callback` (Bearer/state auth) → owner OAuth setup.

- [ ] **Step 1: Write failing tests in `tests/web_server_test.rs`**
  - Assert `POST /admin/import-history` returns `401` without valid Bearer token and `200` with it; assert `GET /api/now-playing` is public and omits internal tokens.
- [ ] **Step 2: Run test to verify it fails**
  - Run: `cargo test --test web_server_test` → FAIL.
- [ ] **Step 3: Implement `routes.rs`, wire `main.rs`, and build minimalist `web/` UI with `hls.js` + **Open in Spotify** button (hidden when `spotify_url` is null)**
- [ ] **Step 4: Run test to verify it passes**
  - Run: `cargo test --test web_server_test` → PASS.
- [ ] **Step 5: Commit**
  - `git add src/web_server web src/main.rs tests/web_server_test.rs && git commit -m "feat: add Axum web server, SSE metadata, and public radio UI"`

---

### Task 8: Packaging & GCP `e2-micro` + Cloudflare Deployment Setup

**Files:**
- Create: `Dockerfile`, `docker-compose.yml`, `.github/workflows/build.yml`, `docs/deploy.md`

- [ ] **Step 1: Write multi-stage `Dockerfile`**
  - Build stage: `rust:1.83-slim` compiling release binary (off-box).
  - Runtime stage: `debian:bookworm-slim` + `ffmpeg` + `rubberband-cli` + `libchromaprint-tools` + binary + `web/`.
- [ ] **Step 2: Write `docker-compose.yml`, GitHub Actions workflow `.github/workflows/build.yml` (publishes image so `e2-micro` never compiles Rust), and `docs/deploy.md`**
  - Include GCP `e2-micro` 2 GB swap setup commands and Cloudflare HLS caching rule.
- [ ] **Step 3: Verify `cargo test --all-targets` passes**
- [ ] **Step 4: Commit**
  - `git add Dockerfile docker-compose.yml .github docs/deploy.md && git commit -m "chore: add Docker packaging, CI build, and GCP e2-micro deploy guide"`
