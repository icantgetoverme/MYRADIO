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
use tokio::sync::{broadcast, mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tracing::{debug, info, warn};

use crate::audio_sources::audius::AudiusSource;
use crate::audio_sources::identity;
use crate::audio_sources::jamendo::JamendoSource;
use crate::audio_sources::local::LocalLibrarySource;
use crate::audio_sources::{AudioSource, ResolvedAudio};
use crate::config::Config;
use crate::radio_brain::{discovery, selector, AnalyzedTrack, CandidateTrack};

use super::{analyzer, sanitize_sample, transition, AudioAnalysis, EngineError, TrackBuffer, CHANNELS, SAMPLE_RATE};

pub const LOOKAHEAD_TARGET: usize = 3;
pub const DEFAULT_MAX_HLS_SEGMENTS: usize = 15;
const HLS_SEGMENT_SECS: &str = "3";
const HLS_PLAYLIST_SIZE: &str = "10";
const DEFAULT_HLS_BITRATE: &str = "320k";
const PCM_CHUNK_FRAMES: usize = 4_096;
const PRUNE_EVERY_BYTES: usize = (SAMPLE_RATE as usize) * CHANNELS * std::mem::size_of::<f32>();
const EVENT_CHANNEL_CAPACITY: usize = 32;
const DEFAULT_RETRY_BACKOFF: Duration = Duration::from_secs(5);
const CMD_FULL_BACKOFF: Duration = Duration::from_millis(50);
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
    pub fn from_channels(
        hls_dir: PathBuf,
        events_tx: broadcast::Sender<NowPlayingEvent>,
        current_rx: watch::Receiver<Option<NowPlayingEvent>>,
    ) -> Self {
        Self {
            hls_dir,
            events_tx,
            current_rx,
        }
    }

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
    pub hls_bitrate: String,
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
            hls_bitrate: DEFAULT_HLS_BITRATE.to_owned(),
            lastfm_base_url: None,
            listenbrainz_base_url: None,
        }
    }
}

struct PreparedTrack {
    candidate: CandidateTrack,
    resolved: ResolvedAudio,
    spotify_url: Option<String>,
}

struct LoadedTrack {
    meta: PreparedTrack,
    buffer: TrackBuffer,
}

#[derive(Debug, FromRow)]
struct SeedTrackRow {
    artist: String,
    title: String,
}

enum PrefetchCommand {
    /// Fetch and decode the next track, sending it over the bounded reply channel.
    RequestDecoded {
        active_keys: HashSet<String>,
        last_analyzed: Option<AnalyzedTrack>,
        last_seed: Option<(String, String)>,
    },
    /// Player already holds 2 decoded buffers; only populate slot 3 metadata + disk path.
    PrepareSlot {
        active_keys: HashSet<String>,
        last_analyzed: Option<AnalyzedTrack>,
        last_seed: Option<(String, String)>,
    },
    /// Record a candidate that failed during transition rendering.
    MarkFailed(String),
}

enum PrefetchReply {
    Decoded(Box<LoadedTrack>),
    Unavailable,
}

const PREFETCH_CMD_CAPACITY: usize = 8;
const PREFETCH_REPLY_CAPACITY: usize = 1;
const QUEUED_METADATA_SLOTS: usize = LOOKAHEAD_TARGET.saturating_sub(2);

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
    fn spawn(ffmpeg_bin: &str, hls_dir: &Path, hls_bitrate: &str) -> Result<Self, EngineError> {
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
            hls_bitrate,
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

/// Returns the default ordered audio source stack (`LocalLibrarySource`, `AudiusSource`, and
/// optionally `JamendoSource` when `JAMENDO_CLIENT_ID` is configured).
pub fn default_sources(config: &Config) -> Vec<Arc<dyn AudioSource>> {
    let local = Arc::new(LocalLibrarySource::new(PathBuf::from(&config.local_music_dir)));
    let max_bytes = config.cache_max_mb.saturating_mul(1024 * 1024);
    let audius = Arc::new(AudiusSource::new(PathBuf::from(&config.cache_dir), max_bytes));
    let mut sources: Vec<Arc<dyn AudioSource>> = vec![local, audius];
    if let Some(client_id) = config.jamendo_client_id.clone() {
        let jamendo = Arc::new(JamendoSource::new(
            client_id,
            PathBuf::from(&config.cache_dir),
            max_bytes,
        ));
        sources.push(jamendo);
    }
    sources
}

/// Spawns the continuous HLS broadcaster task using production defaults.
pub fn spawn_broadcaster(
    pool: SqlitePool,
    config: Config,
    sources: Vec<Arc<dyn AudioSource>>,
) -> BroadcasterHandle {
    let options = BroadcasterOptions {
        hls_bitrate: config.hls_bitrate.clone(),
        ..BroadcasterOptions::default()
    };
    spawn_broadcaster_with_options(pool, config, sources, options)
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

    let mut session = FfmpegSession::spawn("ffmpeg", hls_dir, DEFAULT_HLS_BITRATE)?;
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

    let (cmd_tx, cmd_rx) = mpsc::channel(PREFETCH_CMD_CAPACITY);
    let (reply_tx, mut reply_rx) = mpsc::channel(PREFETCH_REPLY_CAPACITY);
    let (cancel_tx, cancel_rx) = watch::channel(false);

    let worker_handle = tokio::spawn(run_lookahead_worker(
        pool.clone(),
        config,
        sources,
        options.clone(),
        cmd_rx,
        reply_tx,
        cancel_rx,
    ));

    // Player holds strictly <= 2 decoded TrackBuffers (`current` and `next`/`pending_transition`),
    // while the background worker holds only metadata + disk path for lookahead slot 3.
    let mut current: Option<LoadedTrack> = None;
    let mut next: Option<LoadedTrack> = None;
    let mut current_start_frame: usize = 0;
    let mut current_announced = false;
    let mut decode_in_flight = false;
    let mut next_retry_at = Instant::now();
    let mut ffmpeg: Option<FfmpegSession> = None;

    'outer: while !current_tx.is_closed() {
        if next.is_none() && decode_in_flight {
            if let Ok(reply) = reply_rx.try_recv() {
                handle_prefetch_reply(
                    reply,
                    &mut decode_in_flight,
                    &mut next,
                    &mut next_retry_at,
                    options.retry_backoff,
                );
            }
        }

        if current.is_none() {
            if let Some(loaded) = next.take() {
                current = Some(loaded);
                current_start_frame = 0;
                current_announced = false;
            } else {
                match try_request_decoded(
                    &cmd_tx,
                    HashSet::new(),
                    None,
                    None,
                    &mut decode_in_flight,
                    &mut next_retry_at,
                ) {
                    SendOutcome::Closed => break 'outer,
                    SendOutcome::Full => {
                        debug!(
                            backoff_ms = CMD_FULL_BACKOFF.as_millis() as u64,
                            "prefetch command queue full; backing off before retry"
                        );
                        tokio::select! {
                            biased;
                            _ = current_tx.closed() => break 'outer,
                            _ = tokio::time::sleep_until(next_retry_at) => {}
                        }
                        continue 'outer;
                    }
                    SendOutcome::Sent | SendOutcome::Deferred => {}
                }

                if decode_in_flight {
                    tokio::select! {
                        biased;
                        _ = current_tx.closed() => break 'outer,
                        maybe_reply = reply_rx.recv() => {
                            match maybe_reply {
                                Some(reply) => handle_prefetch_reply(
                                    reply,
                                    &mut decode_in_flight,
                                    &mut next,
                                    &mut next_retry_at,
                                    options.retry_backoff,
                                ),
                                None => break 'outer,
                            }
                        }
                    }
                } else {
                    debug!(
                        backoff_ms = options.retry_backoff.as_millis() as u64,
                        "no playable track available; backing off before retry"
                    );
                    tokio::select! {
                        biased;
                        _ = current_tx.closed() => break 'outer,
                        _ = tokio::time::sleep_until(next_retry_at) => {}
                    }
                }
                continue 'outer;
            }
        }

        if ffmpeg.is_none() {
            match FfmpegSession::spawn(&options.ffmpeg_bin, &hls_dir, &options.hls_bitrate) {
                Ok(session) => {
                    info!(hls_dir = %hls_dir.display(), "spawned ffmpeg HLS encoder");
                    ffmpeg = Some(session);
                }
                Err(err) => {
                    warn!(error = %err, "failed to spawn ffmpeg HLS encoder; retrying after backoff");
                    tokio::select! {
                        biased;
                        _ = current_tx.closed() => break 'outer,
                        _ = tokio::time::sleep(options.retry_backoff) => {}
                    }
                    continue 'outer;
                }
            }
        }

        let track_a = current.take().expect("checked current.is_some()");
        if !current_announced {
            announce_track(&pool, &track_a, &events_tx, &current_tx).await;
        }

        let a_meta = track_a.meta;
        let mut a_buf = track_a.buffer;
        if next.is_none() {
            if request_decoded_if_ready(
                &cmd_tx,
                &a_meta,
                &a_buf,
                &mut decode_in_flight,
                &mut next_retry_at,
            ) == SendOutcome::Closed
            {
                break 'outer;
            }
        } else if let Some(track_b) = next.as_ref() {
            send_prepare_slot(&cmd_tx, &a_meta, track_b);
        }
        let a_total_frames = a_buf.samples.len() / a_buf.channels.max(1);
        let mut a_cursor = current_start_frame.min(a_total_frames);
        let mut target_a_end = a_total_frames;
        let mut pending_transition: Option<(PreparedTrack, TrackBuffer, super::TransitionPlan)> =
            None;

        if let Some(track_b) = next.take() {
            match prepare_transition_for_cursor(
                a_buf,
                track_b,
                a_cursor,
                a_total_frames,
                &a_meta,
                &cmd_tx,
            )
            .await
            {
                TransitionPrep::Ready {
                    a_buf: returned_a,
                    b_meta,
                    b_buf,
                    plan,
                } => {
                    a_buf = returned_a;
                    target_a_end = plan.a_body_end_frame.clamp(a_cursor, a_total_frames);
                    pending_transition = Some((b_meta, b_buf, plan));
                }
                TransitionPrep::KeepNext {
                    a_buf: returned_a,
                    track_b,
                } => {
                    a_buf = returned_a;
                    next = Some(track_b);
                }
                TransitionPrep::SkipB { a_buf: returned_a } => {
                    a_buf = returned_a;
                }
                TransitionPrep::Panicked => {
                    current = None;
                    current_start_frame = 0;
                    current_announced = false;
                    continue 'outer;
                }
            }
        }

        // Stream Track A chunk-by-chunk immediately while prefetching/decoding Track B concurrently.
        while a_cursor < target_a_end {
            if current_tx.is_closed() {
                break 'outer;
            }

            if next.is_none() && pending_transition.is_none() {
                if decode_in_flight {
                    if let Ok(reply) = reply_rx.try_recv() {
                        handle_prefetch_reply(
                            reply,
                            &mut decode_in_flight,
                            &mut next,
                            &mut next_retry_at,
                            options.retry_backoff,
                        );
                    }
                } else if request_decoded_if_ready(
                    &cmd_tx,
                    &a_meta,
                    &a_buf,
                    &mut decode_in_flight,
                    &mut next_retry_at,
                ) == SendOutcome::Closed
                {
                    break 'outer;
                }

                if let Some(track_b) = next.take() {
                    send_prepare_slot(&cmd_tx, &a_meta, &track_b);

                    match prepare_transition_for_cursor(
                        a_buf,
                        track_b,
                        a_cursor,
                        a_total_frames,
                        &a_meta,
                        &cmd_tx,
                    )
                    .await
                    {
                        TransitionPrep::Ready {
                            a_buf: returned_a,
                            b_meta,
                            b_buf,
                            plan,
                        } => {
                            a_buf = returned_a;
                            target_a_end = plan.a_body_end_frame.clamp(a_cursor, a_total_frames);
                            pending_transition = Some((b_meta, b_buf, plan));
                            if a_cursor >= target_a_end {
                                break;
                            }
                        }
                        TransitionPrep::KeepNext {
                            a_buf: returned_a,
                            track_b,
                        } => {
                            a_buf = returned_a;
                            next = Some(track_b);
                        }
                        TransitionPrep::SkipB { a_buf: returned_a } => {
                            a_buf = returned_a;
                        }
                        TransitionPrep::Panicked => {
                            current = None;
                            current_start_frame = 0;
                            current_announced = false;
                            continue 'outer;
                        }
                    }
                }
            }

            let chunk_end = (a_cursor + PCM_CHUNK_FRAMES).min(target_a_end);
            let chunk = slice_stereo(&a_buf, a_cursor, chunk_end);
            if !write_or_restart_ffmpeg(&mut ffmpeg, chunk, &options, &hls_dir, &current_tx).await {
                break 'outer;
            }
            if ffmpeg.is_none() {
                if let Some((b_meta, b_buf, _plan)) = pending_transition.take() {
                    drop(a_buf);
                    current = Some(LoadedTrack {
                        meta: b_meta,
                        buffer: b_buf,
                    });
                    current_start_frame = 0;
                    current_announced = false;
                } else if let Some(track_b) = next.take() {
                    drop(a_buf);
                    current = Some(track_b);
                    current_start_frame = 0;
                    current_announced = false;
                } else {
                    current = Some(LoadedTrack {
                        meta: a_meta,
                        buffer: a_buf,
                    });
                    current_start_frame = a_cursor;
                    current_announced = true;
                }
                continue 'outer;
            }
            a_cursor = chunk_end;
        }

        // Release Track A's PCM buffer before announcing or writing the transition PCM.
        drop(a_buf);

        if let Some((b_meta, b_buf, plan)) = pending_transition.take() {
            let track_b = LoadedTrack {
                meta: b_meta,
                buffer: b_buf,
            };
            announce_track(&pool, &track_b, &events_tx, &current_tx).await;

            if !write_or_restart_ffmpeg(
                &mut ffmpeg,
                &plan.transition_pcm,
                &options,
                &hls_dir,
                &current_tx,
            )
            .await
            {
                break 'outer;
            }
            if ffmpeg.is_none() {
                // Track B was already announced; restart cleanly from frame 0 without re-announcing.
                current = Some(track_b);
                current_start_frame = 0;
                current_announced = true;
                continue 'outer;
            }

            let b_total_frames = track_b.buffer.samples.len() / track_b.buffer.channels.max(1);
            current = Some(track_b);
            current_start_frame = plan.b_body_start_frame.min(b_total_frames);
            current_announced = true;
        } else if let Some(track_b) = next.take() {
            current = Some(track_b);
            current_start_frame = 0;
            current_announced = false;
        } else {
            current = None;
            current_start_frame = 0;
            current_announced = false;
        }
    }

    let _ = cancel_tx.send(true);
    drop(cmd_tx);
    worker_handle.abort();
    let _ = worker_handle.await;

    if let Some(session) = ffmpeg.take() {
        let _ = session.abort().await;
    }
    prune_segments_async(&hls_dir, options.max_segments).await;
}

enum TransitionPrep {
    Ready {
        a_buf: TrackBuffer,
        b_meta: PreparedTrack,
        b_buf: TrackBuffer,
        plan: super::TransitionPlan,
    },
    KeepNext {
        a_buf: TrackBuffer,
        track_b: LoadedTrack,
    },
    SkipB {
        a_buf: TrackBuffer,
    },
    Panicked,
}

async fn prepare_transition_for_cursor(
    a_buf: TrackBuffer,
    track_b: LoadedTrack,
    a_cursor: usize,
    a_total_frames: usize,
    a_meta: &PreparedTrack,
    cmd_tx: &mpsc::Sender<PrefetchCommand>,
) -> TransitionPrep {
    let b_meta = track_b.meta;
    let b_buf = track_b.buffer;
    let render_res = tokio::task::spawn_blocking(move || {
        let res = transition::render_transition(&a_buf, &b_buf, None);
        (a_buf, b_buf, res)
    })
    .await;

    match render_res {
        Ok((a_buf, b_buf, Ok(plan))) => {
            if a_cursor <= plan.a_body_end_frame && a_cursor <= a_total_frames {
                TransitionPrep::Ready {
                    a_buf,
                    b_meta,
                    b_buf,
                    plan,
                }
            } else {
                // Track B arrived after Track A passed its planned exit bar; finish A cleanly
                // and start B from frame 0 with no rewind or glitch.
                TransitionPrep::KeepNext {
                    a_buf,
                    track_b: LoadedTrack {
                        meta: b_meta,
                        buffer: b_buf,
                    },
                }
            }
        }
        Ok((a_buf, _b_buf, Err(err))) => {
            warn!(
                track_a = %a_meta.candidate.track_key,
                track_b = %b_meta.candidate.track_key,
                error = %err,
                "transition render failed; skipping candidate B"
            );
            let _ = cmd_tx.try_send(PrefetchCommand::MarkFailed(b_meta.candidate.track_key));
            TransitionPrep::SkipB { a_buf }
        }
        Err(err) => {
            warn!(
                track_a = %a_meta.candidate.track_key,
                track_b = %b_meta.candidate.track_key,
                error = %err,
                "transition worker task panicked; skipping candidate B"
            );
            let _ = cmd_tx.try_send(PrefetchCommand::MarkFailed(b_meta.candidate.track_key));
            TransitionPrep::Panicked
        }
    }
}

fn handle_prefetch_reply(
    reply: PrefetchReply,
    decode_in_flight: &mut bool,
    next: &mut Option<LoadedTrack>,
    next_retry_at: &mut Instant,
    retry_backoff: Duration,
) {
    *decode_in_flight = false;
    match reply {
        PrefetchReply::Decoded(loaded) => {
            *next = Some(*loaded);
        }
        PrefetchReply::Unavailable => {
            *next_retry_at = Instant::now() + retry_backoff;
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SendOutcome {
    Sent,
    Deferred,
    Full,
    Closed,
}

fn try_request_decoded(
    cmd_tx: &mpsc::Sender<PrefetchCommand>,
    active_keys: HashSet<String>,
    last_analyzed: Option<AnalyzedTrack>,
    last_seed: Option<(String, String)>,
    decode_in_flight: &mut bool,
    next_retry_at: &mut Instant,
) -> SendOutcome {
    if *decode_in_flight || Instant::now() < *next_retry_at {
        return SendOutcome::Deferred;
    }
    match cmd_tx.try_send(PrefetchCommand::RequestDecoded {
        active_keys,
        last_analyzed,
        last_seed,
    }) {
        Ok(()) => {
            *decode_in_flight = true;
            SendOutcome::Sent
        }
        Err(mpsc::error::TrySendError::Full(_)) => {
            *next_retry_at = Instant::now() + CMD_FULL_BACKOFF;
            SendOutcome::Full
        }
        Err(mpsc::error::TrySendError::Closed(_)) => SendOutcome::Closed,
    }
}

fn request_decoded_if_ready(
    cmd_tx: &mpsc::Sender<PrefetchCommand>,
    a_meta: &PreparedTrack,
    a_buf: &TrackBuffer,
    decode_in_flight: &mut bool,
    next_retry_at: &mut Instant,
) -> SendOutcome {
    if *decode_in_flight || Instant::now() < *next_retry_at {
        return SendOutcome::Deferred;
    }
    let mut active_keys = HashSet::with_capacity(2);
    active_keys.insert(a_meta.candidate.track_key.clone());
    try_request_decoded(
        cmd_tx,
        active_keys,
        Some(AnalyzedTrack {
            track_key: a_meta.candidate.track_key.clone(),
            bpm: a_buf.analysis.bpm,
            key_camelot: a_buf.analysis.key_camelot.clone(),
        }),
        Some((
            a_meta.candidate.artist.clone(),
            a_meta.candidate.title.clone(),
        )),
        decode_in_flight,
        next_retry_at,
    )
}

fn send_prepare_slot(
    cmd_tx: &mpsc::Sender<PrefetchCommand>,
    a_meta: &PreparedTrack,
    track_b: &LoadedTrack,
) {
    let mut active_keys = HashSet::with_capacity(2);
    active_keys.insert(a_meta.candidate.track_key.clone());
    active_keys.insert(track_b.meta.candidate.track_key.clone());
    let _ = cmd_tx.try_send(PrefetchCommand::PrepareSlot {
        active_keys,
        last_analyzed: Some(analyzed_from_loaded(track_b)),
        last_seed: Some((
            track_b.meta.candidate.artist.clone(),
            track_b.meta.candidate.title.clone(),
        )),
    });
}

struct SelectionContext<'a> {
    pool: &'a SqlitePool,
    config: &'a Config,
    sources: &'a [Arc<dyn AudioSource>],
    options: &'a BroadcasterOptions,
    http_client: &'a Client,
}

async fn run_lookahead_worker(
    pool: SqlitePool,
    config: Config,
    sources: Vec<Arc<dyn AudioSource>>,
    options: BroadcasterOptions,
    mut cmd_rx: mpsc::Receiver<PrefetchCommand>,
    reply_tx: mpsc::Sender<PrefetchReply>,
    mut cancel_rx: watch::Receiver<bool>,
) {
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
    let mut queued: VecDeque<PreparedTrack> = VecDeque::new();
    let mut pending_cmds: VecDeque<PrefetchCommand> = VecDeque::new();

    let ctx = SelectionContext {
        pool: &pool,
        config: &config,
        sources: &sources,
        options: &options,
        http_client: &http_client,
    };

    loop {
        let cmd = if let Some(cmd) = pending_cmds.pop_front() {
            cmd
        } else {
            tokio::select! {
                biased;
                _ = cancel_rx.changed() => break,
                maybe_cmd = cmd_rx.recv() => match maybe_cmd {
                    Some(cmd) => cmd,
                    None => break,
                },
            }
        };

        // Drain any pending commands without discarding non-MarkFailed items: apply MarkFailed
        // immediately and preserve RequestDecoded / PrepareSlot in FIFO order.
        while let Ok(next_cmd) = cmd_rx.try_recv() {
            match next_cmd {
                PrefetchCommand::MarkFailed(key) => {
                    failed_keys.insert(key);
                }
                other => pending_cmds.push_back(other),
            }
        }

        match cmd {
            PrefetchCommand::MarkFailed(key) => {
                failed_keys.insert(key);
            }
            PrefetchCommand::RequestDecoded {
                active_keys,
                last_analyzed,
                last_seed,
            } => {
                let maybe_loaded = tokio::select! {
                    biased;
                    _ = cancel_rx.changed() => break,
                    loaded = worker_load_next_decoded(
                        &ctx,
                        &mut queued,
                        &active_keys,
                        last_analyzed.as_ref(),
                        last_seed.as_ref().map(|(a, t)| (a.as_str(), t.as_str())),
                        &mut failed_keys,
                        &mut selection_seq,
                    ) => loaded,
                };
                let reply = maybe_loaded
                    .map_or(PrefetchReply::Unavailable, |loaded| {
                        PrefetchReply::Decoded(Box::new(loaded))
                    });
                tokio::select! {
                    biased;
                    _ = cancel_rx.changed() => break,
                    res = reply_tx.send(reply) => {
                        if res.is_err() {
                            break;
                        }
                    }
                }
            }
            PrefetchCommand::PrepareSlot {
                active_keys,
                last_analyzed,
                last_seed,
            } => {
                queued.retain(|p| {
                    !active_keys.contains(&p.candidate.track_key)
                        && !failed_keys.contains(&p.candidate.track_key)
                });
                if queued.len() >= QUEUED_METADATA_SLOTS {
                    continue;
                }
                let mut excluded = active_keys;
                for item in &queued {
                    excluded.insert(item.candidate.track_key.clone());
                }
                let maybe_prepared = tokio::select! {
                    biased;
                    _ = cancel_rx.changed() => break,
                    prepared = fetch_and_prepare_next(
                        &ctx,
                        last_analyzed.as_ref(),
                        last_seed.as_ref().map(|(a, t)| (a.as_str(), t.as_str())),
                        &excluded,
                        &mut failed_keys,
                        &mut selection_seq,
                    ) => prepared,
                };
                if let Some(prepared) = maybe_prepared {
                    queued.push_back(prepared);
                }
            }
        }
    }
}

async fn worker_load_next_decoded(
    ctx: &SelectionContext<'_>,
    queued: &mut VecDeque<PreparedTrack>,
    active_keys: &HashSet<String>,
    last_analyzed: Option<&AnalyzedTrack>,
    seed_override: Option<(&str, &str)>,
    failed_keys: &mut FailedKeyCache,
    selection_seq: &mut u64,
) -> Option<LoadedTrack> {
    while let Some(prepared) = queued.pop_front() {
        if active_keys.contains(&prepared.candidate.track_key)
            || failed_keys.contains(&prepared.candidate.track_key)
        {
            continue;
        }
        match decode_and_cache(ctx.pool, prepared).await {
            Ok(loaded) => return Some(loaded),
            Err((failed_key, err)) => {
                warn!(track_key = %failed_key, error = %err, "failed decoding queued track; skipping");
                failed_keys.insert(failed_key);
            }
        }
    }

    fetch_and_decode_next(
        ctx,
        last_analyzed,
        seed_override,
        active_keys,
        failed_keys,
        selection_seq,
    )
    .await
}

async fn fetch_and_decode_next(
    ctx: &SelectionContext<'_>,
    last_track: Option<&AnalyzedTrack>,
    seed_override: Option<(&str, &str)>,
    excluded_active: &HashSet<String>,
    failed_keys: &mut FailedKeyCache,
    selection_seq: &mut u64,
) -> Option<LoadedTrack> {
    for _ in 0..MAX_CONSECUTIVE_MISSES {
        let prepared = fetch_and_prepare_next(
            ctx,
            last_track,
            seed_override,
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

    // Hold the same roll across retries for this slot so a dead discovery #1 tries
    // discovery #2 (and remaining discovery candidates) before falling back to favorites.
    let roll = (*selection_seq % 10) as f64 / 10.0;
    *selection_seq = selection_seq.wrapping_add(1);
    let mut cached_discovery: Option<Vec<crate::radio_brain::DiscoveryCandidate>> = None;

    for _ in 0..MAX_CONSECUTIVE_MISSES {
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

        let mut excluded_keys = excluded_active.clone();
        excluded_keys.extend(failed_keys.active_keys());

        let candidate = match selector::select_next_track_with_exclusions(
            ctx.pool,
            hour,
            last_track,
            discovery_candidates,
            roll,
            &excluded_keys,
        )
        .await
        {
            Ok(cand) => cand,
            Err(err) => {
                debug!(error = %err, "selector returned no eligible candidate");
                return None;
            }
        };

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

        return Some(PreparedTrack {
            candidate,
            resolved,
            spotify_url,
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

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use std::f64::consts::PI;

    struct StaticSource(HashMap<String, ResolvedAudio>);

    #[async_trait]
    impl AudioSource for StaticSource {
        async fn find(
            &self,
            candidate: &CandidateTrack,
        ) -> Result<Option<ResolvedAudio>, crate::audio_sources::SourceError> {
            Ok(self.0.get(&candidate.track_key).cloned())
        }
    }

    fn write_test_wav(path: &Path) {
        let frames = (SAMPLE_RATE as usize) / 4;
        let data_bytes = (frames * CHANNELS * 2) as u32;
        let byte_rate = SAMPLE_RATE * (CHANNELS as u32) * 2;
        let block_align = (CHANNELS * 2) as u16;
        let mut buf = Vec::with_capacity(44 + data_bytes as usize);
        buf.extend_from_slice(b"RIFF");
        buf.extend_from_slice(&(36 + data_bytes).to_le_bytes());
        buf.extend_from_slice(b"WAVEfmt ");
        buf.extend_from_slice(&16u32.to_le_bytes());
        buf.extend_from_slice(&1u16.to_le_bytes());
        buf.extend_from_slice(&(CHANNELS as u16).to_le_bytes());
        buf.extend_from_slice(&SAMPLE_RATE.to_le_bytes());
        buf.extend_from_slice(&byte_rate.to_le_bytes());
        buf.extend_from_slice(&block_align.to_le_bytes());
        buf.extend_from_slice(&16u16.to_le_bytes());
        buf.extend_from_slice(b"data");
        buf.extend_from_slice(&data_bytes.to_le_bytes());
        for frame in 0..frames {
            let s = ((2.0 * PI * 440.0 * frame as f64) / f64::from(SAMPLE_RATE)).sin() * 0.2;
            let q = (s.clamp(-1.0, 1.0) * i16::MAX as f64) as i16;
            buf.extend_from_slice(&q.to_le_bytes());
            buf.extend_from_slice(&q.to_le_bytes());
        }
        std::fs::write(path, buf).expect("write test wav");
    }

    fn test_resolved(path: PathBuf, key: &str, url: &str) -> ResolvedAudio {
        ResolvedAudio {
            path,
            title: key.to_owned(),
            artist: "Test Artist".to_owned(),
            source_kind: "local".to_owned(),
            source_ref: format!("local:{key}"),
            isrc: None,
            spotify_url: Some(url.to_owned()),
            cover_url: None,
            external_url: None,
        }
    }

    #[tokio::test]
    async fn worker_preserves_request_decoded_behind_prepare_slot_and_mark_failed() {
        let dir = std::env::temp_dir().join(format!(
            "spotify_radio_worker_drain_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let wav_path = dir.join("ok.wav");
        write_test_wav(&wav_path);

        let pool = crate::db::init_pool("sqlite::memory:")
            .await
            .expect("init db");
        let now = Utc::now();
        for (key, listens, url) in [
            ("trk_bad", 3, "https://open.spotify.com/track/1111111111111111111111"),
            ("trk_good", 1, "https://open.spotify.com/track/2222222222222222222222"),
        ] {
            sqlx::query("INSERT INTO tracks (track_key, title, artist, spotify_url) VALUES (?, ?, 'Artist', ?)")
                .bind(key)
                .bind(key)
                .bind(url)
                .execute(&pool)
                .await
                .expect("insert track");
            for idx in 0..listens {
                let ts = format!(
                    "{}-{:02}-{:02}T{:02}:1{idx}:00Z",
                    chrono::Datelike::year(&now),
                    chrono::Datelike::month(&now),
                    chrono::Datelike::day(&now),
                    now.hour()
                );
                sqlx::query("INSERT INTO listens (played_at, track_key, ms_played, skipped) VALUES (?, ?, 180000, 0)")
                    .bind(&ts)
                    .bind(key)
                    .execute(&pool)
                    .await
                    .expect("insert listen");
            }
        }

        let mut map = HashMap::new();
        map.insert(
            "trk_bad".to_owned(),
            test_resolved(
                wav_path.clone(),
                "trk_bad",
                "https://open.spotify.com/track/1111111111111111111111",
            ),
        );
        map.insert(
            "trk_good".to_owned(),
            test_resolved(
                wav_path,
                "trk_good",
                "https://open.spotify.com/track/2222222222222222222222",
            ),
        );

        let config = Config {
            bind_addr: "127.0.0.1:0".to_owned(),
            database_url: "sqlite::memory:".to_owned(),
            admin_token: "test".to_owned(),
            local_music_dir: dir.to_string_lossy().into_owned(),
            hls_dir: dir.join("hls").to_string_lossy().into_owned(),
            hls_bitrate: "320k".to_owned(),
            cache_dir: dir.join("cache").to_string_lossy().into_owned(),
            cache_max_mb: 16,
            spotify_client_id: None,
            spotify_client_secret: None,
            spotify_redirect_uri: None,
            lastfm_api_key: None,
            acoustid_api_key: None,
            jamendo_client_id: None,
            audius_trending_enabled: false,
            audius_genres: Vec::new(),
        };

        let (cmd_tx, cmd_rx) = mpsc::channel(PREFETCH_CMD_CAPACITY);
        let (reply_tx, mut reply_rx) = mpsc::channel(PREFETCH_REPLY_CAPACITY);
        let (cancel_tx, cancel_rx) = watch::channel(false);

        // Queue PrepareSlot -> MarkFailed -> RequestDecoded BEFORE spawning the worker so all 3
        // sit in cmd_rx together; the old try_recv loop silently dropped RequestDecoded.
        cmd_tx
            .try_send(PrefetchCommand::PrepareSlot {
                active_keys: HashSet::new(),
                last_analyzed: None,
                last_seed: None,
            })
            .expect("send PrepareSlot");
        cmd_tx
            .try_send(PrefetchCommand::MarkFailed("trk_bad".to_owned()))
            .expect("send MarkFailed");
        cmd_tx
            .try_send(PrefetchCommand::RequestDecoded {
                active_keys: HashSet::new(),
                last_analyzed: None,
                last_seed: None,
            })
            .expect("send RequestDecoded");

        let worker = tokio::spawn(run_lookahead_worker(
            pool.clone(),
            config,
            vec![Arc::new(StaticSource(map))],
            BroadcasterOptions::default(),
            cmd_rx,
            reply_tx,
            cancel_rx,
        ));

        let reply = tokio::time::timeout(Duration::from_secs(5), reply_rx.recv())
            .await
            .expect("RequestDecoded must not be dropped or deadlock")
            .expect("worker must send reply");
        match reply {
            PrefetchReply::Decoded(loaded) => {
                assert_eq!(
                    loaded.meta.candidate.track_key, "trk_good",
                    "MarkFailed(trk_bad) must be applied before selecting trk_good"
                );
            }
            PrefetchReply::Unavailable => panic!("expected trk_good to decode"),
        }

        let _ = cancel_tx.send(true);
        drop(cmd_tx);
        worker.abort();
        let _ = worker.await;
        pool.close().await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn try_request_decoded_backs_off_on_full_and_detects_closed() {
        let before = Instant::now();
        let mut retry_at = before;

        let (full_tx, _full_rx) = mpsc::channel(1);
        full_tx
            .try_send(PrefetchCommand::MarkFailed("occupy".to_owned()))
            .expect("fill channel");
        let mut in_flight = false;
        assert_eq!(
            try_request_decoded(
                &full_tx,
                HashSet::new(),
                None,
                None,
                &mut in_flight,
                &mut retry_at
            ),
            SendOutcome::Full
        );
        assert!(
            !in_flight,
            "Full error must leave decode_in_flight false for retry"
        );
        assert!(
            retry_at >= before + CMD_FULL_BACKOFF,
            "Full error must advance next_retry_at into the future to avoid busy-spinning"
        );
        assert_eq!(
            try_request_decoded(
                &full_tx,
                HashSet::new(),
                None,
                None,
                &mut in_flight,
                &mut retry_at
            ),
            SendOutcome::Deferred,
            "subsequent call before next_retry_at must defer without re-sending"
        );

        retry_at = Instant::now();
        let (open_tx, _open_rx) = mpsc::channel(1);
        assert_eq!(
            try_request_decoded(
                &open_tx,
                HashSet::new(),
                None,
                None,
                &mut in_flight,
                &mut retry_at
            ),
            SendOutcome::Sent
        );
        assert!(in_flight, "Ok(()) must set decode_in_flight true");
        assert_eq!(
            try_request_decoded(
                &open_tx,
                HashSet::new(),
                None,
                None,
                &mut in_flight,
                &mut retry_at
            ),
            SendOutcome::Deferred
        );

        let (closed_tx, closed_rx) = mpsc::channel(1);
        drop(closed_rx);
        in_flight = false;
        retry_at = Instant::now();
        assert_eq!(
            try_request_decoded(
                &closed_tx,
                HashSet::new(),
                None,
                None,
                &mut in_flight,
                &mut retry_at
            ),
            SendOutcome::Closed,
            "Closed channel must return Closed so broadcaster exits cleanly"
        );
        assert!(!in_flight);
    }
}
