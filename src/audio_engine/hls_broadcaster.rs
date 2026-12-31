use std::collections::{HashMap, HashSet, VecDeque};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant as StdInstant, SystemTime, UNIX_EPOCH};

use chrono::{Timelike, Utc};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use sqlx::{FromRow, SqlitePool};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::{Child, ChildStderr, ChildStdin, Command};
use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tracing::{debug, info, warn};

use crate::audio_sources::audius::AudiusSource;
use crate::audio_sources::identity;
use crate::audio_sources::local::LocalLibrarySource;
use crate::audio_sources::{AudioSource, ResolvedAudio};
use crate::config::Config;
use crate::radio_brain::{discovery, mood, selector, AnalyzedTrack, CandidateTrack};

use super::{analyzer, sanitize_sample, transition, AudioAnalysis, EngineError, TrackBuffer, CHANNELS, SAMPLE_RATE};

pub const LOOKAHEAD_TARGET: usize = 3;
pub const DEFAULT_MAX_HLS_SEGMENTS: usize = 15;
const HLS_SEGMENT_SECS: &str = "3";
const HLS_PLAYLIST_SIZE: &str = "10";
const HLS_BITRATE: &str = "128k";
const PCM_CHUNK_FRAMES: usize = 4_096;
const PRUNE_EVERY_BYTES: usize = (SAMPLE_RATE as usize) * CHANNELS * std::mem::size_of::<f32>();
const EVENT_CHANNEL_CAPACITY: usize = 32;
const DEFAULT_RETRY_BACKOFF: Duration = Duration::from_secs(5);
const MAX_CONSECUTIVE_MISSES: usize = 16;
const FAILED_KEY_TTL: Duration = Duration::from_secs(5 * 60);
const MAX_FAILED_KEYS: usize = 128;
const MAX_STDERR_BYTES: usize = 64 * 1024;
const DISCOVERY_ROLL_THRESHOLD: f64 = 0.70;
const DISCOVERY_TIMEOUT_SECS: u64 = 5;
const FFMPEG_FINISH_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_PACE_BEHIND: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NowPlayingEvent {
    pub track_key: String,
    pub title: String,
    pub artist: String,
    pub mood: String,
    pub bpm: Option<f64>,
    pub key_camelot: Option<String>,
    pub spotify_url: Option<String>,
    pub cover_url: Option<String>,
    pub source_kind: String,
    pub started_at: String,
}

#[derive(Clone)]
pub struct BroadcasterHandle {
    pub hls_dir: PathBuf,
    events_tx: broadcast::Sender<NowPlayingEvent>,
    current_rx: watch::Receiver<Option<NowPlayingEvent>>,
}

impl BroadcasterHandle {
    pub fn subscribe(&self) -> broadcast::Receiver<NowPlayingEvent> {
        self.events_tx.subscribe()
    }

    pub fn current(&self) -> Option<NowPlayingEvent> {
        self.current_rx.borrow().clone()
    }
}

#[derive(Debug, Clone)]
pub struct BroadcasterOptions {
    pub pace_realtime: bool,
    pub max_segments: usize,
    pub retry_backoff: Duration,
    pub ffmpeg_bin: String,
    pub lastfm_base_url: Option<String>,
    pub listenbrainz_base_url: Option<String>,
}

impl Default for BroadcasterOptions {
    fn default() -> Self {
        Self {
            pace_realtime: true,
            max_segments: DEFAULT_MAX_HLS_SEGMENTS,
            retry_backoff: DEFAULT_RETRY_BACKOFF,
            ffmpeg_bin: "ffmpeg".to_owned(),
            lastfm_base_url: None,
            listenbrainz_base_url: None,
        }
    }
}

struct PreparedTrack {
    candidate: CandidateTrack,
    resolved: ResolvedAudio,
    spotify_url: Option<String>,
    cached_analysis: Option<AnalyzedTrack>,
}

struct LoadedTrack {
    meta: PreparedTrack,
    buffer: TrackBuffer,
}

#[derive(Debug, FromRow)]
struct CachedAnalysisRow {
    track_key: String,
    bpm: Option<f64>,
    key_camelot: Option<String>,
}

#[derive(Debug, FromRow)]
struct SeedTrackRow {
    artist: String,
    title: String,
}

#[derive(Debug, FromRow)]
struct FallbackTrackRow {
    track_key: String,
    title: String,
    artist: String,
    spotify_url: Option<String>,
    cover_url: Option<String>,
    isrc: Option<String>,
}

struct FailedKeyCache {
    entries: HashMap<String, StdInstant>,
    ttl: Duration,
    max_entries: usize,
}

impl FailedKeyCache {
    fn new(ttl: Duration, max_entries: usize) -> Self {
        Self {
            entries: HashMap::new(),
            ttl,
            max_entries,
        }
    }

    fn prune_expired(&mut self, now: StdInstant) {
        self.entries
            .retain(|_, inserted| now.duration_since(*inserted) < self.ttl);
    }

    fn contains(&mut self, key: &str) -> bool {
        let now = StdInstant::now();
        self.prune_expired(now);
        self.entries.contains_key(key)
    }

    fn active_keys(&mut self) -> HashSet<String> {
        let now = StdInstant::now();
        self.prune_expired(now);
        self.entries.keys().cloned().collect()
    }

    fn insert(&mut self, key: String) {
        let now = StdInstant::now();
        self.prune_expired(now);
        if self.entries.len() >= self.max_entries && !self.entries.contains_key(&key) {
            if let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(_, ts)| **ts)
                .map(|(k, _)| k.clone())
            {
                self.entries.remove(&oldest);
            }
        }
        self.entries.insert(key, now);
    }
}

struct FfmpegSession {
    child: Child,
    stdin: Option<ChildStdin>,
    stderr_task: JoinHandle<String>,
    byte_buf: Vec<u8>,
    bytes_since_prune: usize,
    next_deadline: Option<Instant>,
}

impl FfmpegSession {
    fn spawn(ffmpeg_bin: &str, hls_dir: &Path) -> Result<Self, EngineError> {
        std::fs::create_dir_all(hls_dir)?;
        let start_number = next_segment_number(hls_dir);
        let segment_pattern = hls_dir.join("seg_%06d.ts").to_string_lossy().into_owned();
        let playlist_path = hls_dir.join("index.m3u8").to_string_lossy().into_owned();

        let mut cmd = Command::new(ffmpeg_bin);
        cmd.args([
            "-hide_banner",
            "-loglevel",
            "warning",
            "-y",
            "-f",
            "f32le",
            "-ar",
            &SAMPLE_RATE.to_string(),
            "-ac",
            &CHANNELS.to_string(),
            "-i",
            "pipe:0",
            "-c:a",
            "aac",
            "-b:a",
            HLS_BITRATE,
            "-ar",
            &SAMPLE_RATE.to_string(),
            "-ac",
            &CHANNELS.to_string(),
            "-f",
            "hls",
            "-hls_time",
            HLS_SEGMENT_SECS,
            "-hls_list_size",
            HLS_PLAYLIST_SIZE,
            "-hls_flags",
            "delete_segments+append_list+omit_endlist",
            "-start_number",
            &start_number.to_string(),
            "-hls_segment_filename",
            &segment_pattern,
            &playlist_path,
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

        let mut child = cmd.spawn().map_err(|err| {
            EngineError::Tool(format!("failed to spawn ffmpeg ({ffmpeg_bin}): {err}"))
        })?;
        let stdin = child.stdin.take();
        let stderr = child.stderr.take().expect("stderr was piped");
        let stderr_task = tokio::spawn(drain_async_stderr(stderr));

        Ok(Self {
            child,
            stdin,
            stderr_task,
            byte_buf: Vec::with_capacity(PCM_CHUNK_FRAMES * CHANNELS * std::mem::size_of::<f32>()),
            bytes_since_prune: 0,
            next_deadline: None,
        })
    }

    async fn write_samples(
        &mut self,
        samples: &[f32],
        pace_realtime: bool,
        hls_dir: &Path,
        max_segments: usize,
        shutdown_tx: &watch::Sender<Option<NowPlayingEvent>>,
    ) -> Result<bool, EngineError> {
        let chunk_samples = PCM_CHUNK_FRAMES * CHANNELS;
        for chunk in samples.chunks(chunk_samples) {
            if shutdown_tx.is_closed() {
                return Ok(false);
            }

            self.byte_buf.clear();
            self.byte_buf.reserve(std::mem::size_of_val(chunk));
            for &sample in chunk {
                self.byte_buf
                    .extend_from_slice(&sanitize_sample(sample).to_le_bytes());
            }

            if pace_realtime {
                let chunk_frames = chunk.len() / CHANNELS;
                let chunk_dur = Duration::from_secs_f64(chunk_frames as f64 / f64::from(SAMPLE_RATE));
                let now = Instant::now();
                let deadline = match self.next_deadline {
                    Some(prev) if now.saturating_duration_since(prev) <= MAX_PACE_BEHIND => prev,
                    _ => now,
                };
                if deadline > now {
                    tokio::select! {
                        _ = tokio::time::sleep_until(deadline) => {}
                        _ = shutdown_tx.closed() => return Ok(false),
                    }
                }
                self.next_deadline = Some(deadline + chunk_dur);
            }

            let Some(stdin) = self.stdin.as_mut() else {
                return Err(EngineError::Tool("ffmpeg stdin already closed".to_owned()));
            };
            stdin.write_all(&self.byte_buf).await.map_err(|err| {
                EngineError::Tool(format!("failed writing PCM to ffmpeg stdin: {err}"))
            })?;

            self.bytes_since_prune = self.bytes_since_prune.saturating_add(self.byte_buf.len());
            if self.bytes_since_prune >= PRUNE_EVERY_BYTES {
                self.bytes_since_prune = 0;
                prune_segments_async(hls_dir, max_segments).await;
            }
        }
        Ok(true)
    }

    async fn finish(mut self, timeout: Duration) -> Result<String, EngineError> {
        drop(self.stdin.take());
        let status = match tokio::time::timeout(timeout, self.child.wait()).await {
            Ok(Ok(status)) => status,
            Ok(Err(err)) => {
                let _ = self.stderr_task.await;
                return Err(EngineError::Tool(format!("waiting on ffmpeg failed: {err}")));
            }
            Err(_) => {
                let _ = self.child.kill().await;
                let _ = self.child.wait().await;
                let stderr = self.stderr_task.await.unwrap_or_default();
                return Err(EngineError::Tool(format!(
                    "ffmpeg timed out while finalizing HLS output: {stderr}"
                )));
            }
        };
        let stderr = self.stderr_task.await.unwrap_or_default();
        if !status.success() {
            return Err(EngineError::Tool(format!(
                "ffmpeg exited with status {status}: {stderr}"
            )));
        }
        Ok(stderr)
    }

    async fn abort(mut self) -> String {
        drop(self.stdin.take());
        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
        self.stderr_task.await.unwrap_or_default()
    }
}

/// Returns the default ordered audio source stack (`LocalLibrarySource`, then `AudiusSource`).
pub fn default_sources(config: &Config) -> Vec<Arc<dyn AudioSource>> {
    let local = Arc::new(LocalLibrarySource::new(PathBuf::from(&config.local_music_dir)));
    let max_bytes = config.cache_max_mb.saturating_mul(1024 * 1024);
    let audius = Arc::new(AudiusSource::new(PathBuf::from(&config.cache_dir), max_bytes));
    vec![local, audius]
}

/// Spawns the continuous HLS broadcaster task using production defaults.
pub fn spawn_broadcaster(
    pool: SqlitePool,
    config: Config,
    sources: Vec<Arc<dyn AudioSource>>,
) -> BroadcasterHandle {
    spawn_broadcaster_with_options(pool, config, sources, BroadcasterOptions::default())
}

/// Spawns the continuous HLS broadcaster task with configurable pacing, pruning, and endpoints.
///
/// The background task exits cleanly and terminates its `ffmpeg` child once all clones of the
/// returned [`BroadcasterHandle`] are dropped.
pub fn spawn_broadcaster_with_options(
    pool: SqlitePool,
    config: Config,
    sources: Vec<Arc<dyn AudioSource>>,
    options: BroadcasterOptions,
) -> BroadcasterHandle {
    let hls_dir = PathBuf::from(&config.hls_dir);
    let (events_tx, _) = broadcast::channel(EVENT_CHANNEL_CAPACITY);
    let (current_tx, current_rx) = watch::channel(None);

    let task_events_tx = events_tx.clone();
    let task_hls_dir = hls_dir.clone();
    tokio::spawn(async move {
        run_broadcaster_loop(pool, config, sources, options, task_hls_dir, task_events_tx, current_tx).await;
    });

    BroadcasterHandle {
        hls_dir,
        events_tx,
        current_rx,
    }
}

/// Encodes a finite slice of interleaved stereo `f32` PCM at [`SAMPLE_RATE`] into HLS
/// (`index.m3u8` + `.ts` segments) inside `hls_dir` using `ffmpeg`, then prunes to `max_segments`.
pub async fn stream_pcm_to_hls(
    hls_dir: &Path,
    pcm: &[f32],
    max_segments: usize,
) -> Result<(), EngineError> {
    if pcm.is_empty() {
        return Err(EngineError::InvalidBuffer(
            "cannot stream empty PCM buffer to HLS".to_owned(),
        ));
    }
    if !pcm.len().is_multiple_of(CHANNELS) {
        return Err(EngineError::InvalidBuffer(format!(
            "PCM buffer length {} is not divisible by channel count {CHANNELS}",
            pcm.len()
        )));
    }

    let (open_tx, _open_rx) = watch::channel(None);

    let mut session = FfmpegSession::spawn("ffmpeg", hls_dir)?;
    if let Err(err) = session
        .write_samples(pcm, false, hls_dir, max_segments, &open_tx)
        .await
    {
        let stderr = session.abort().await;
        return Err(EngineError::Tool(format!("{err}; stderr: {stderr}")));
    }
    session.finish(FFMPEG_FINISH_TIMEOUT).await?;
    prune_segments_async(hls_dir, max_segments).await;
    Ok(())
}

/// Prunes the oldest `.ts`/`.aac` HLS segment files in `hls_dir` so at most `max_segments` remain.
///
/// Missing or empty directories return `Ok(0)`. Playlists (`index.m3u8`) and other non-segment
/// files are never removed.
pub fn prune_hls_segments(hls_dir: &Path, max_segments: usize) -> std::io::Result<usize> {
    if !hls_dir.exists() {
        return Ok(0);
    }

    struct SegmentEntry {
        path: PathBuf,
        name: String,
        modified: SystemTime,
    }

    let mut segments = Vec::new();
    for entry in std::fs::read_dir(hls_dir)? {
        let entry = entry?;
        let path = entry.path();
        if !is_hls_segment_file(&path) {
            continue;
        }
        let meta = match entry.metadata() {
            Ok(meta) if meta.is_file() => meta,
            _ => continue,
        };
        let modified = meta.modified().unwrap_or(UNIX_EPOCH);
        let name = entry.file_name().to_string_lossy().into_owned();
        segments.push(SegmentEntry {
            path,
            name,
            modified,
        });
    }

    if segments.len() <= max_segments {
        return Ok(0);
    }

    segments.sort_by(|a, b| a.modified.cmp(&b.modified).then_with(|| a.name.cmp(&b.name)));
    let to_remove = segments.len() - max_segments;
    let mut removed = 0usize;

    for seg in segments.into_iter().take(to_remove) {
        match std::fs::remove_file(&seg.path) {
            Ok(()) => removed += 1,
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err) => return Err(err),
        }
    }

    Ok(removed)
}

async fn run_broadcaster_loop(
    pool: SqlitePool,
    config: Config,
    sources: Vec<Arc<dyn AudioSource>>,
    options: BroadcasterOptions,
    hls_dir: PathBuf,
    events_tx: broadcast::Sender<NowPlayingEvent>,
    current_tx: watch::Sender<Option<NowPlayingEvent>>,
) {
    if let Err(err) = tokio::fs::create_dir_all(&hls_dir).await {
        warn!(dir = %hls_dir.display(), error = %err, "failed to create HLS directory");
    }

    let http_client = Client::builder()
        .timeout(Duration::from_secs(DISCOVERY_TIMEOUT_SECS))
        .build()
        .unwrap_or_else(|err| {
            warn!(error = %err, "failed to build HTTP client for discovery; using default");
            Client::new()
        });

    let base_history_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM play_history")
        .fetch_one(&pool)
        .await
        .unwrap_or(0);
    let mut selection_seq = base_history_count.max(0) as u64;
    let mut failed_keys = FailedKeyCache::new(FAILED_KEY_TTL, MAX_FAILED_KEYS);

    // Strictly cap in-memory decoded PCM buffers to at most 2 (`current` and `next`),
    // while `queued` holds metadata + disk path for the 3rd lookahead slot.
    let mut current: Option<LoadedTrack> = None;
    let mut next: Option<LoadedTrack> = None;
    let mut queued: VecDeque<PreparedTrack> = VecDeque::new();
    let mut current_start_frame: usize = 0;
    let mut current_announced = false;
    let mut ffmpeg: Option<FfmpegSession> = None;

    let mut ctx = SelectionContext {
        pool: &pool,
        config: &config,
        sources: &sources,
        options: &options,
        http_client: &http_client,
    };

    while !current_tx.is_closed() {
        fill_lookahead(
            &mut ctx,
            &mut current,
            &mut next,
            &mut queued,
            &mut failed_keys,
            &mut selection_seq,
        )
        .await;

        if current.is_none() {
            debug!(
                backoff_ms = options.retry_backoff.as_millis() as u64,
                "no playable track available; backing off before retry"
            );
            tokio::select! {
                _ = tokio::time::sleep(options.retry_backoff) => {}
                _ = current_tx.closed() => break,
            }
            continue;
        }

        if ffmpeg.is_none() {
            match FfmpegSession::spawn(&options.ffmpeg_bin, &hls_dir) {
                Ok(session) => {
                    info!(hls_dir = %hls_dir.display(), "spawned ffmpeg HLS encoder");
                    ffmpeg = Some(session);
                }
                Err(err) => {
                    warn!(error = %err, "failed to spawn ffmpeg HLS encoder; retrying after backoff");
                    tokio::select! {
                        _ = tokio::time::sleep(options.retry_backoff) => {}
                        _ = current_tx.closed() => break,
                    }
                    continue;
                }
            }
        }

        let track_a = current.take().expect("checked current.is_some()");
        let a_total_frames = track_a.buffer.samples.len() / track_a.buffer.channels.max(1);
        let a_start = current_start_frame.min(a_total_frames);

        if !current_announced {
            announce_track(&pool, &track_a, &events_tx, &current_tx).await;
        }

        // If we have a decoded `next` track, render its DJ transition and play A's body + transition.
        if let Some(track_b) = next.take() {
            let a_meta = track_a.meta;
            let b_meta = track_b.meta;
            let a_buf = track_a.buffer;
            let b_buf = track_b.buffer;
            let render_res = tokio::task::spawn_blocking(move || {
                let res = transition::render_transition(&a_buf, &b_buf, None);
                (a_buf, b_buf, res)
            })
            .await;

            match render_res {
                Ok((a_buf, b_buf, Ok(plan))) => {
                    let a_end = plan.a_body_end_frame.clamp(a_start, a_total_frames);
                    let body_slice = slice_stereo(&a_buf, a_start, a_end);
                    if !write_or_restart_ffmpeg(
                        &mut ffmpeg,
                        body_slice,
                        &options,
                        &hls_dir,
                        &current_tx,
                    )
                    .await
                    {
                        break;
                    }

                    let track_b = LoadedTrack {
                        meta: b_meta,
                        buffer: b_buf,
                    };
                    // Announce Track B as its transition enters on-air.
                    announce_track(&pool, &track_b, &events_tx, &current_tx).await;
                    current_announced = true;

                    if !write_or_restart_ffmpeg(
                        &mut ffmpeg,
                        &plan.transition_pcm,
                        &options,
                        &hls_dir,
                        &current_tx,
                    )
                    .await
                    {
                        break;
                    }

                    let b_total_frames =
                        track_b.buffer.samples.len() / track_b.buffer.channels.max(1);
                    current = Some(track_b);
                    current_start_frame = plan.b_body_start_frame.min(b_total_frames);
                }
                Ok((a_buf, _b_buf, Err(err))) => {
                    warn!(
                        track_a = %a_meta.candidate.track_key,
                        track_b = %b_meta.candidate.track_key,
                        error = %err,
                        "transition render failed; skipping candidate B"
                    );
                    failed_keys.insert(b_meta.candidate.track_key);
                    let body_slice = slice_stereo(&a_buf, a_start, a_total_frames);
                    if !write_or_restart_ffmpeg(
                        &mut ffmpeg,
                        body_slice,
                        &options,
                        &hls_dir,
                        &current_tx,
                    )
                    .await
                    {
                        break;
                    }
                    current = None;
                    current_start_frame = 0;
                    current_announced = false;
                }
                Err(err) => {
                    warn!(
                        track_a = %a_meta.candidate.track_key,
                        track_b = %b_meta.candidate.track_key,
                        error = %err,
                        "transition worker task panicked; skipping candidate B"
                    );
                    failed_keys.insert(b_meta.candidate.track_key);
                    current = None;
                    current_start_frame = 0;
                    current_announced = false;
                }
            }
        } else {
            // Single-track or exhausted-lookahead fallback: play the rest of A cleanly.
            let body_slice = slice_stereo(&track_a.buffer, a_start, a_total_frames);
            if !write_or_restart_ffmpeg(&mut ffmpeg, body_slice, &options, &hls_dir, &current_tx)
                .await
            {
                break;
            }
            current = None;
            current_start_frame = 0;
            current_announced = false;
        }
    }

    if let Some(session) = ffmpeg.take() {
        let _ = session.abort().await;
    }
    prune_segments_async(&hls_dir, options.max_segments).await;
}

struct SelectionContext<'a> {
    pool: &'a SqlitePool,
    config: &'a Config,
    sources: &'a [Arc<dyn AudioSource>],
    options: &'a BroadcasterOptions,
    http_client: &'a Client,
}

async fn fill_lookahead(
    ctx: &mut SelectionContext<'_>,
    current: &mut Option<LoadedTrack>,
    next: &mut Option<LoadedTrack>,
    queued: &mut VecDeque<PreparedTrack>,
    failed_keys: &mut FailedKeyCache,
    selection_seq: &mut u64,
) {
    // 1. Ensure `current` is populated (decoded).
    if current.is_none() {
        *current = promote_next_decoded(ctx, next, queued, failed_keys).await;
        if current.is_none() {
            let excluded = collect_active_keys(current, next, queued);
            *current = fetch_and_decode_next(
                ctx,
                None,
                &excluded,
                failed_keys,
                selection_seq,
            )
            .await;
        }
    }

    if current.is_none() {
        return;
    }

    // 2. Ensure `next` is populated (decoded; strictly <= 2 decoded buffers in RAM).
    if next.is_none() {
        while let Some(prepared) = queued.pop_front() {
            match decode_and_cache(ctx.pool, prepared).await {
                Ok(loaded) => {
                    *next = Some(loaded);
                    break;
                }
                Err((failed_key, err)) => {
                    warn!(track_key = %failed_key, error = %err, "failed decoding queued track; skipping");
                    failed_keys.insert(failed_key);
                }
            }
        }
        if next.is_none() {
            let last_analyzed = current.as_ref().map(analyzed_from_loaded);
            let excluded = collect_active_keys(current, next, queued);
            *next = fetch_and_decode_next(
                ctx,
                last_analyzed.as_ref(),
                &excluded,
                failed_keys,
                selection_seq,
            )
            .await;
        }
    }

    // 3. Fill the remaining lookahead slot(s) up to LOOKAHEAD_TARGET with metadata + path only.
    while active_pipeline_len(current, next, queued) < LOOKAHEAD_TARGET {
        let last_analyzed = queued
            .back()
            .and_then(|p| p.cached_analysis.clone())
            .or_else(|| next.as_ref().map(analyzed_from_loaded))
            .or_else(|| current.as_ref().map(analyzed_from_loaded));
        let seed_meta = queued
            .back()
            .map(|p| (p.candidate.artist.clone(), p.candidate.title.clone()))
            .or_else(|| {
                next.as_ref()
                    .map(|l| (l.meta.candidate.artist.clone(), l.meta.candidate.title.clone()))
            })
            .or_else(|| {
                current
                    .as_ref()
                    .map(|l| (l.meta.candidate.artist.clone(), l.meta.candidate.title.clone()))
            });
        let excluded = collect_active_keys(current, next, queued);
        match fetch_and_prepare_next(
            ctx,
            last_analyzed.as_ref(),
            seed_meta.as_ref().map(|(a, t)| (a.as_str(), t.as_str())),
            &excluded,
            failed_keys,
            selection_seq,
        )
        .await
        {
            Some(prepared) => queued.push_back(prepared),
            None => break,
        }
    }
}

async fn promote_next_decoded(
    ctx: &SelectionContext<'_>,
    next: &mut Option<LoadedTrack>,
    queued: &mut VecDeque<PreparedTrack>,
    failed_keys: &mut FailedKeyCache,
) -> Option<LoadedTrack> {
    if let Some(loaded) = next.take() {
        return Some(loaded);
    }
    while let Some(prepared) = queued.pop_front() {
        match decode_and_cache(ctx.pool, prepared).await {
            Ok(loaded) => return Some(loaded),
            Err((failed_key, err)) => {
                warn!(track_key = %failed_key, error = %err, "failed decoding queued track; skipping");
                failed_keys.insert(failed_key);
            }
        }
    }
    None
}

async fn fetch_and_decode_next(
    ctx: &SelectionContext<'_>,
    last_track: Option<&AnalyzedTrack>,
    excluded_active: &HashSet<String>,
    failed_keys: &mut FailedKeyCache,
    selection_seq: &mut u64,
) -> Option<LoadedTrack> {
    for _ in 0..MAX_CONSECUTIVE_MISSES {
        let prepared = fetch_and_prepare_next(
            ctx,
            last_track,
            None,
            excluded_active,
            failed_keys,
            selection_seq,
        )
        .await?;
        match decode_and_cache(ctx.pool, prepared).await {
            Ok(loaded) => return Some(loaded),
            Err((failed_key, err)) => {
                warn!(track_key = %failed_key, error = %err, "audio decode failed; skipping candidate");
                failed_keys.insert(failed_key);
            }
        }
    }
    None
}

async fn fetch_and_prepare_next(
    ctx: &SelectionContext<'_>,
    last_track: Option<&AnalyzedTrack>,
    seed_override: Option<(&str, &str)>,
    excluded_active: &HashSet<String>,
    failed_keys: &mut FailedKeyCache,
    selection_seq: &mut u64,
) -> Option<PreparedTrack> {
    if ctx.sources.is_empty() {
        return None;
    }

    let mut cached_discovery: Option<Vec<crate::radio_brain::DiscoveryCandidate>> = None;

    for _ in 0..MAX_CONSECUTIVE_MISSES {
        let roll = (*selection_seq % 10) as f64 / 10.0;
        *selection_seq = selection_seq.wrapping_add(1);

        let hour = Utc::now().hour() as u8;
        let discovery_candidates = if roll >= DISCOVERY_ROLL_THRESHOLD {
            if cached_discovery.is_none() {
                let seed = match seed_override {
                    Some((artist, title)) => Some((artist.to_owned(), title.to_owned())),
                    None => load_discovery_seed(ctx.pool, last_track).await,
                };
                let fetched = if let Some((artist, title)) = seed {
                    fetch_discovery(ctx, &artist, &title).await
                } else {
                    Vec::new()
                };
                cached_discovery = Some(fetched);
            }
            cached_discovery.as_deref().unwrap_or(&[])
        } else {
            &[]
        };

        let mut candidate = match selector::select_next_track_with_discovery(
            ctx.pool,
            hour,
            last_track,
            discovery_candidates,
            roll,
        )
        .await
        {
            Ok(cand) => cand,
            Err(err) => {
                debug!(error = %err, "selector returned no candidate");
                return None;
            }
        };

        if excluded_active.contains(&candidate.track_key)
            || failed_keys.contains(&candidate.track_key)
        {
            let failed_snapshot = failed_keys.active_keys();
            let fallback =
                pick_fallback_candidate(ctx.pool, hour, excluded_active, &failed_snapshot).await?;
            candidate = fallback;
        }

        let resolved = match resolve_from_sources(ctx.sources, &candidate).await {
            Some(resolved) => resolved,
            None => {
                warn!(
                    track_key = %candidate.track_key,
                    title = %candidate.title,
                    artist = %candidate.artist,
                    "no audio source resolved candidate; skipping"
                );
                failed_keys.insert(candidate.track_key);
                continue;
            }
        };

        let spotify_url = match identity::resolve_spotify_url(
            &resolved,
            ctx.config.acoustid_api_key.as_deref(),
        )
        .await
        {
            Ok(url) => url.or_else(|| candidate.spotify_url.clone()),
            Err(err) => {
                warn!(
                    track_key = %candidate.track_key,
                    error = %err,
                    "resolve_spotify_url failed; skipping candidate"
                );
                failed_keys.insert(candidate.track_key);
                continue;
            }
        };

        let cached_analysis = load_cached_analysis(ctx.pool, &candidate.track_key).await;
        return Some(PreparedTrack {
            candidate,
            resolved,
            spotify_url,
            cached_analysis,
        });
    }

    None
}

async fn fetch_discovery(
    ctx: &SelectionContext<'_>,
    artist: &str,
    title: &str,
) -> Vec<crate::radio_brain::DiscoveryCandidate> {
    let lastfm_key = ctx.config.lastfm_api_key.as_deref();
    match (
        ctx.options.lastfm_base_url.as_deref(),
        ctx.options.listenbrainz_base_url.as_deref(),
    ) {
        (Some(lastfm_url), Some(lb_url)) => {
            discovery::fetch_similar_tracks_with_client(
                ctx.http_client,
                lastfm_url,
                lb_url,
                artist,
                title,
                lastfm_key,
            )
            .await
        }
        _ => discovery::fetch_similar_tracks(artist, title, lastfm_key).await,
    }
}

async fn load_discovery_seed(
    pool: &SqlitePool,
    last_track: Option<&AnalyzedTrack>,
) -> Option<(String, String)> {
    if let Some(last) = last_track {
        if let Ok(Some(row)) = sqlx::query_as::<_, SeedTrackRow>(
            "SELECT artist, title FROM tracks WHERE track_key = ?",
        )
        .bind(&last.track_key)
        .fetch_optional(pool)
        .await
        {
            return Some((row.artist, row.title));
        }
    }

    if let Ok(Some(row)) = sqlx::query_as::<_, SeedTrackRow>(
        "SELECT t.artist, t.title \
         FROM play_history ph \
         JOIN tracks t ON t.track_key = ph.track_key \
         ORDER BY ph.played_at DESC, ph.id DESC \
         LIMIT 1",
    )
    .fetch_optional(pool)
    .await
    {
        return Some((row.artist, row.title));
    }

    sqlx::query_as::<_, SeedTrackRow>(
        "SELECT artist, title FROM tracks ORDER BY track_key ASC LIMIT 1",
    )
    .fetch_optional(pool)
    .await
    .ok()
    .flatten()
    .map(|row| (row.artist, row.title))
}

async fn pick_fallback_candidate(
    pool: &SqlitePool,
    hour: u8,
    excluded_active: &HashSet<String>,
    failed_keys: &HashSet<String>,
) -> Option<CandidateTrack> {
    let mood_label = mood::build_hourly_profile(pool, hour)
        .await
        .map(|p| p.label)
        .unwrap_or_else(|_| "neutral".to_owned());

    let rows: Vec<FallbackTrackRow> = sqlx::query_as(
        "SELECT t.track_key, t.title, t.artist, t.spotify_url, t.cover_url, t.isrc \
         FROM tracks t \
         LEFT JOIN ( \
             SELECT track_key, MAX(played_at) AS last_played \
             FROM play_history \
             GROUP BY track_key \
         ) ph ON ph.track_key = t.track_key \
         ORDER BY ph.last_played IS NOT NULL ASC, ph.last_played ASC, t.track_key ASC",
    )
    .fetch_all(pool)
    .await
    .ok()?;

    rows.into_iter()
        .find(|row| {
            !excluded_active.contains(&row.track_key) && !failed_keys.contains(&row.track_key)
        })
        .map(|row| CandidateTrack {
            track_key: row.track_key,
            title: row.title,
            artist: row.artist,
            spotify_url: row.spotify_url,
            cover_url: row.cover_url,
            isrc: row.isrc,
            mood_label,
            is_discovery: false,
        })
}

async fn resolve_from_sources(
    sources: &[Arc<dyn AudioSource>],
    candidate: &CandidateTrack,
) -> Option<ResolvedAudio> {
    for source in sources {
        match source.find(candidate).await {
            Ok(Some(resolved)) => return Some(resolved),
            Ok(None) => continue,
            Err(err) => {
                warn!(
                    track_key = %candidate.track_key,
                    error = %err,
                    "audio source returned error; trying next source"
                );
            }
        }
    }
    None
}

async fn decode_and_cache(
    pool: &SqlitePool,
    prepared: PreparedTrack,
) -> Result<LoadedTrack, (String, EngineError)> {
    let track_key = prepared.candidate.track_key.clone();
    let path = prepared.resolved.path.clone();
    let buffer = tokio::task::spawn_blocking(move || analyzer::decode_to_track_buffer(&path))
        .await
        .map_err(|err| (track_key.clone(), EngineError::Tool(format!("decode task join error: {err}"))))?
        .map_err(|err| (track_key.clone(), err))?;

    if buffer.channels != CHANNELS || buffer.sample_rate != SAMPLE_RATE {
        return Err((
            track_key,
            EngineError::InvalidBuffer(format!(
                "expected {SAMPLE_RATE} Hz / {CHANNELS} ch, got {} Hz / {} ch",
                buffer.sample_rate, buffer.channels
            )),
        ));
    }

    persist_track_metadata(pool, &prepared, &buffer.analysis).await;
    persist_audio_analysis(pool, &prepared.candidate.track_key, &buffer.analysis).await;

    Ok(LoadedTrack {
        meta: prepared,
        buffer,
    })
}

async fn load_cached_analysis(pool: &SqlitePool, track_key: &str) -> Option<AnalyzedTrack> {
    let row = sqlx::query_as::<_, CachedAnalysisRow>(
        "SELECT track_key, bpm, key_camelot FROM audio_analysis WHERE track_key = ?",
    )
    .bind(track_key)
    .fetch_optional(pool)
    .await
    .ok()??;
    Some(AnalyzedTrack {
        track_key: row.track_key,
        bpm: row.bpm,
        key_camelot: row.key_camelot,
    })
}

async fn persist_track_metadata(
    pool: &SqlitePool,
    prepared: &PreparedTrack,
    analysis: &AudioAnalysis,
) {
    let duration_ms = (analysis.duration_secs * 1000.0).round() as i64;
    let cover_url = prepared
        .resolved
        .cover_url
        .as_deref()
        .or(prepared.candidate.cover_url.as_deref());
    let isrc = prepared
        .resolved
        .isrc
        .as_deref()
        .or(prepared.candidate.isrc.as_deref());

    if let Err(err) = sqlx::query(
        "INSERT INTO tracks (track_key, title, artist, duration_ms, isrc, spotify_url, cover_url, source_kind, source_ref, updated_at) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, datetime('now')) \
         ON CONFLICT(track_key) DO UPDATE SET \
             duration_ms = COALESCE(excluded.duration_ms, tracks.duration_ms), \
             isrc = COALESCE(excluded.isrc, tracks.isrc), \
             spotify_url = COALESCE(excluded.spotify_url, tracks.spotify_url), \
             cover_url = COALESCE(excluded.cover_url, tracks.cover_url), \
             source_kind = excluded.source_kind, \
             source_ref = excluded.source_ref, \
             updated_at = datetime('now')",
    )
    .bind(&prepared.candidate.track_key)
    .bind(&prepared.candidate.title)
    .bind(&prepared.candidate.artist)
    .bind(duration_ms)
    .bind(isrc)
    .bind(prepared.spotify_url.as_deref())
    .bind(cover_url)
    .bind(&prepared.resolved.source_kind)
    .bind(&prepared.resolved.source_ref)
    .execute(pool)
    .await
    {
        warn!(
            track_key = %prepared.candidate.track_key,
            error = %err,
            "failed to upsert track metadata"
        );
    }
}

async fn persist_audio_analysis(pool: &SqlitePool, track_key: &str, analysis: &AudioAnalysis) {
    if let Err(err) = sqlx::query(
        "INSERT INTO audio_analysis (track_key, bpm, key_camelot, downbeat_offset_secs, duration_secs, best_exit_bar_start, best_exit_bar_end, intro_lufs, global_lufs, analyzed_at) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, datetime('now')) \
         ON CONFLICT(track_key) DO UPDATE SET \
             bpm = excluded.bpm, \
             key_camelot = excluded.key_camelot, \
             downbeat_offset_secs = excluded.downbeat_offset_secs, \
             duration_secs = excluded.duration_secs, \
             best_exit_bar_start = excluded.best_exit_bar_start, \
             best_exit_bar_end = excluded.best_exit_bar_end, \
             intro_lufs = excluded.intro_lufs, \
             global_lufs = excluded.global_lufs, \
             analyzed_at = datetime('now')",
    )
    .bind(track_key)
    .bind(analysis.bpm)
    .bind(analysis.key_camelot.as_deref())
    .bind(analysis.downbeat_offset_secs)
    .bind(analysis.duration_secs)
    .bind(analysis.best_exit_bar_start)
    .bind(analysis.best_exit_bar_end)
    .bind(analysis.intro_lufs)
    .bind(analysis.global_lufs)
    .execute(pool)
    .await
    {
        warn!(track_key = %track_key, error = %err, "failed to cache audio_analysis");
    }
}

async fn announce_track(
    pool: &SqlitePool,
    loaded: &LoadedTrack,
    events_tx: &broadcast::Sender<NowPlayingEvent>,
    current_tx: &watch::Sender<Option<NowPlayingEvent>>,
) {
    let started_at = Utc::now().to_rfc3339();
    let event = NowPlayingEvent {
        track_key: loaded.meta.candidate.track_key.clone(),
        title: loaded.meta.candidate.title.clone(),
        artist: loaded.meta.candidate.artist.clone(),
        mood: loaded.meta.candidate.mood_label.clone(),
        bpm: loaded.buffer.analysis.bpm,
        key_camelot: loaded.buffer.analysis.key_camelot.clone(),
        spotify_url: loaded.meta.spotify_url.clone(),
        cover_url: loaded
            .meta
            .resolved
            .cover_url
            .clone()
            .or_else(|| loaded.meta.candidate.cover_url.clone()),
        source_kind: loaded.meta.resolved.source_kind.clone(),
        started_at: started_at.clone(),
    };

    if let Err(err) = sqlx::query(
        "INSERT INTO play_history (track_key, played_at, mood, source_kind) VALUES (?, ?, ?, ?)",
    )
    .bind(&event.track_key)
    .bind(&started_at)
    .bind(&event.mood)
    .bind(&event.source_kind)
    .execute(pool)
    .await
    {
        warn!(track_key = %event.track_key, error = %err, "failed to record play_history");
    }

    let _ = current_tx.send(Some(event.clone()));
    let _ = events_tx.send(event);
}

async fn write_or_restart_ffmpeg(
    ffmpeg: &mut Option<FfmpegSession>,
    samples: &[f32],
    options: &BroadcasterOptions,
    hls_dir: &Path,
    shutdown_tx: &watch::Sender<Option<NowPlayingEvent>>,
) -> bool {
    if samples.is_empty() {
        return !shutdown_tx.is_closed();
    }

    let write_res = match ffmpeg.as_mut() {
        Some(session) => {
            session
                .write_samples(
                    samples,
                    options.pace_realtime,
                    hls_dir,
                    options.max_segments,
                    shutdown_tx,
                )
                .await
        }
        None => Err(EngineError::Tool("ffmpeg session unavailable".to_owned())),
    };

    match write_res {
        Ok(keep_running) => keep_running,
        Err(err) => {
            let stderr = match ffmpeg.take() {
                Some(session) => session.abort().await,
                None => String::new(),
            };
            warn!(error = %err, stderr = %stderr, "ffmpeg write failed; will respawn encoder");
            prune_segments_async(hls_dir, options.max_segments).await;
            tokio::select! {
                _ = tokio::time::sleep(options.retry_backoff) => true,
                _ = shutdown_tx.closed() => false,
            }
        }
    }
}

fn slice_stereo(buffer: &TrackBuffer, start_frame: usize, end_frame: usize) -> &[f32] {
    let total_frames = buffer.samples.len() / CHANNELS;
    let start = start_frame.min(total_frames);
    let end = end_frame.clamp(start, total_frames);
    &buffer.samples[start * CHANNELS..end * CHANNELS]
}

fn analyzed_from_loaded(loaded: &LoadedTrack) -> AnalyzedTrack {
    AnalyzedTrack {
        track_key: loaded.meta.candidate.track_key.clone(),
        bpm: loaded.buffer.analysis.bpm,
        key_camelot: loaded.buffer.analysis.key_camelot.clone(),
    }
}

fn active_pipeline_len(
    current: &Option<LoadedTrack>,
    next: &Option<LoadedTrack>,
    queued: &VecDeque<PreparedTrack>,
) -> usize {
    usize::from(current.is_some()) + usize::from(next.is_some()) + queued.len()
}

fn collect_active_keys(
    current: &Option<LoadedTrack>,
    next: &Option<LoadedTrack>,
    queued: &VecDeque<PreparedTrack>,
) -> HashSet<String> {
    let mut keys = HashSet::with_capacity(LOOKAHEAD_TARGET);
    if let Some(c) = current {
        keys.insert(c.meta.candidate.track_key.clone());
    }
    if let Some(n) = next {
        keys.insert(n.meta.candidate.track_key.clone());
    }
    for item in queued {
        keys.insert(item.candidate.track_key.clone());
    }
    keys
}

fn is_hls_segment_file(path: &Path) -> bool {
    path.extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("ts") || ext.eq_ignore_ascii_case("aac"))
}

fn next_segment_number(hls_dir: &Path) -> u64 {
    let Ok(entries) = std::fs::read_dir(hls_dir) else {
        return 0;
    };
    let mut max_num: Option<u64> = None;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if let Some(num_str) = name_str
            .strip_prefix("seg_")
            .and_then(|s| s.strip_suffix(".ts"))
        {
            if let Ok(num) = num_str.parse::<u64>() {
                max_num = Some(max_num.map_or(num, |prev| prev.max(num)));
            }
        }
    }
    max_num.map_or(0, |n| n.saturating_add(1))
}

async fn prune_segments_async(hls_dir: &Path, max_segments: usize) {
    let dir = hls_dir.to_path_buf();
    match tokio::task::spawn_blocking(move || prune_hls_segments(&dir, max_segments)).await {
        Ok(Ok(_)) => {}
        Ok(Err(err)) => warn!(dir = %hls_dir.display(), error = %err, "failed to prune HLS segments"),
        Err(err) => warn!(dir = %hls_dir.display(), error = %err, "HLS prune task join error"),
    }
}

async fn drain_async_stderr(mut stderr: ChildStderr) -> String {
    let mut captured = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        match stderr.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                if captured.len() < MAX_STDERR_BYTES {
                    let remaining = MAX_STDERR_BYTES - captured.len();
                    captured.extend_from_slice(&buf[..n.min(remaining)]);
                }
            }
        }
    }
    String::from_utf8_lossy(&captured).trim().to_string()
}
