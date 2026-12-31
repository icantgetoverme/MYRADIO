pub mod analyzer;
pub mod dj_slot;
pub mod hls_broadcaster;
pub mod transition;

pub use hls_broadcaster::{
    default_sources, prune_hls_segments, spawn_broadcaster, BroadcasterHandle, NowPlayingEvent,
};

use std::f64::consts::PI;
use std::io::Read;
use std::process::{Child, ChildStderr, ExitStatus};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use thiserror::Error;

pub const SAMPLE_RATE: u32 = 44_100;
pub const CHANNELS: usize = 2;

#[derive(Debug, Error)]
pub enum EngineError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("audio decode error: {0}")]
    Decode(String),
    #[error("invalid audio buffer: {0}")]
    InvalidBuffer(String),
    #[error("external audio tool error: {0}")]
    Tool(String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct AudioAnalysis {
    pub bpm: Option<f64>,
    pub downbeat_offset_secs: f64,
    pub key_camelot: Option<String>,
    pub duration_secs: f64,
    pub best_exit_bar_start: Option<f64>,
    pub best_exit_bar_end: Option<f64>,
    pub intro_lufs: f64,
    pub global_lufs: f64,
}

#[derive(Debug, Clone)]
pub struct TrackBuffer {
    pub sample_rate: u32,
    pub channels: usize,
    pub samples: Vec<f32>,
    pub analysis: AudioAnalysis,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransitionStyle {
    Crossfade,
    OverlayQuietIntro,
    EchoOutDrop,
    ShortFallback,
}

#[derive(Debug, Clone)]
pub struct TransitionPlan {
    pub style: TransitionStyle,
    pub applied_tempo_ratio: Option<f64>,
    pub a_body_end_frame: usize,
    pub b_body_start_frame: usize,
    pub transition_pcm: Vec<f32>,
    pub total_transition_frames: usize,
}

#[inline]
pub(crate) fn sanitize_sample(sample: f32) -> f32 {
    if sample.is_finite() {
        sample
    } else {
        0.0
    }
}

/// Direct Form II Transposed biquad filter used across loudness, EQ, and sweep stages.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Biquad {
    b0: f64,
    b1: f64,
    b2: f64,
    a1: f64,
    a2: f64,
    z1: f64,
    z2: f64,
}

impl Biquad {
    pub(crate) fn new(b0: f64, b1: f64, b2: f64, a1: f64, a2: f64) -> Self {
        Self {
            b0,
            b1,
            b2,
            a1,
            a2,
            z1: 0.0,
            z2: 0.0,
        }
    }

    pub(crate) fn butterworth_lowpass(cutoff_hz: f64, sample_rate: f64) -> Self {
        let freq = cutoff_hz.clamp(10.0, sample_rate * 0.45);
        let q = std::f64::consts::FRAC_1_SQRT_2;
        let w0 = 2.0 * PI * freq / sample_rate;
        let cos_w0 = w0.cos();
        let alpha = w0.sin() / (2.0 * q);
        let a0 = 1.0 + alpha;
        let b1 = 1.0 - cos_w0;
        let b0 = b1 * 0.5;
        let b2 = b0;
        let a1 = -2.0 * cos_w0;
        let a2 = 1.0 - alpha;
        Self::new(b0 / a0, b1 / a0, b2 / a0, a1 / a0, a2 / a0)
    }

    pub(crate) fn butterworth_highpass(cutoff_hz: f64, sample_rate: f64) -> Self {
        let freq = cutoff_hz.clamp(10.0, sample_rate * 0.45);
        let q = std::f64::consts::FRAC_1_SQRT_2;
        let w0 = 2.0 * PI * freq / sample_rate;
        let cos_w0 = w0.cos();
        let alpha = w0.sin() / (2.0 * q);
        let a0 = 1.0 + alpha;
        let b0 = (1.0 + cos_w0) * 0.5;
        let b1 = -(1.0 + cos_w0);
        let b2 = b0;
        let a1 = -2.0 * cos_w0;
        let a2 = 1.0 - alpha;
        Self::new(b0 / a0, b1 / a0, b2 / a0, a1 / a0, a2 / a0)
    }

    pub(crate) fn set_highpass_coeffs(&mut self, cutoff_hz: f64, sample_rate: f64) {
        let updated = Self::butterworth_highpass(cutoff_hz, sample_rate);
        self.b0 = updated.b0;
        self.b1 = updated.b1;
        self.b2 = updated.b2;
        self.a1 = updated.a1;
        self.a2 = updated.a2;
    }

    #[inline]
    pub(crate) fn process(&mut self, x: f64) -> f64 {
        let y = self.b0 * x + self.z1;
        self.z1 = self.b1 * x - self.a1 * y + self.z2;
        self.z2 = self.b2 * x - self.a2 * y;
        y
    }
}

const MAX_STDERR_BYTES: usize = 64 * 1024;
const CHILD_POLL_INTERVAL: Duration = Duration::from_millis(25);

/// Drains a child's stderr pipe on a background thread, retaining at most 64 KiB
/// so noisy tools cannot block on a full pipe or blow memory on `e2-micro`.
pub(crate) fn drain_capped_stderr(mut stderr: ChildStderr) -> JoinHandle<String> {
    thread::spawn(move || {
        let mut captured = Vec::new();
        let mut buf = [0u8; 4096];
        loop {
            match stderr.read(&mut buf) {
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
    })
}

/// Waits for `child` up to `timeout`; kills and reaps it and returns `Ok(None)` on timeout.
pub(crate) fn wait_child_with_timeout(
    child: &mut Child,
    timeout: Duration,
) -> Result<Option<ExitStatus>, std::io::Error> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child.try_wait()? {
            return Ok(Some(status));
        }
        let now = Instant::now();
        if now >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return Ok(None);
        }
        thread::sleep(CHILD_POLL_INTERVAL.min(deadline - now));
    }
}
