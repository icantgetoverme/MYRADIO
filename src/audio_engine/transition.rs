use std::f64::consts::FRAC_PI_2;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::analyzer::resample_stereo_linear;
use super::{
    dj_slot, drain_capped_stderr, sanitize_sample, wait_child_with_timeout, Biquad, EngineError,
    TrackBuffer, TransitionPlan, TransitionStyle, CHANNELS, SAMPLE_RATE,
};

const MIN_BEATMATCH_DURATION_SECS: f64 = 32.0;
const MAX_TEMPO_DIFF_RATIO: f64 = 0.10;
const QUIET_INTRO_DELTA_DB: f64 = 8.0;
const CROSSOVER_HZ: f64 = 200.0;
const OVERLAP_BARS: usize = 4;
const MAX_OVERLAP_SECS: f64 = 16.0;
const SHORT_FALLBACK_SECS: f64 = 2.0;
const LIMITER_THRESHOLD: f32 = 0.75;
const LIMITER_CEILING: f32 = 0.99;
const ACTIVE_PEAK_THRESHOLD: f32 = 1e-3;
const ACTIVE_SCAN_BLOCK_FRAMES: usize = 1024;
const RUBBERBAND_TIMEOUT: Duration = Duration::from_secs(15);

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Renders the DJ transition PCM between tracks `a` and `b` using the 6-rule mixing engine.
pub fn render_transition(
    a: &TrackBuffer,
    b: &TrackBuffer,
    dj_clip: Option<&[f32]>,
) -> Result<TransitionPlan, EngineError> {
    validate_buffer(a, "A")?;
    validate_buffer(b, "B")?;

    let a_total_frames = a.samples.len() / a.channels;
    let b_total_frames = b.samples.len() / b.channels;
    let a_dur = a_total_frames as f64 / a.sample_rate as f64;
    let b_dur = b_total_frames as f64 / b.sample_rate as f64;

    if a_dur < MIN_BEATMATCH_DURATION_SECS || b_dur < MIN_BEATMATCH_DURATION_SECS {
        return Ok(render_short_fallback(a, b, dj_clip));
    }

    let tempo_ratio = select_tempo_ratio(a.analysis.bpm, b.analysis.bpm);
    let Some(ratio) = tempo_ratio else {
        return Ok(render_echo_out_drop(a, b, dj_clip));
    };

    let bpm_a = a.analysis.bpm.expect("tempo_ratio implies bpm_a is Some");
    let bpm_b = b.analysis.bpm.expect("tempo_ratio implies bpm_b is Some");
    let effective_bpm = bpm_a * ratio;

    let is_quiet_intro = b.analysis.intro_lufs < b.analysis.global_lufs - QUIET_INTRO_DELTA_DB;
    let style = if is_quiet_intro {
        TransitionStyle::OverlayQuietIntro
    } else {
        TransitionStyle::Crossfade
    };

    // Determine A's best exit bar (Rule 1) aligned to phrase/downbeat (Rule 2).
    let bar_secs_a = 4.0 * 60.0 / bpm_a;
    let Some((exit_start_secs, exit_end_secs)) = resolve_exit_bar(a, bar_secs_a, a_dur) else {
        return Ok(render_short_fallback(a, b, dj_clip));
    };
    let a_exit_start_src = secs_to_frame(exit_start_secs, a.sample_rate).min(a_total_frames.saturating_sub(1));
    let a_exit_end_src = secs_to_frame(exit_end_secs, a.sample_rate).clamp(a_exit_start_src + 1, a_total_frames);

    // Slice only the loop bar region from A (keeps RAM lean on e2-micro).
    let raw_bar_a = extract_stereo_44k(a, a_exit_start_src, a_exit_end_src);
    if raw_bar_a.is_empty() {
        return Ok(render_short_fallback(a, b, dj_clip));
    }

    // Target overlap duration based on OVERLAP_BARS at the effective matched BPM.
    let target_bar_secs = 4.0 * 60.0 / effective_bpm.max(bpm_b * 0.5).max(40.0);
    let max_overlap_frames = (MAX_OVERLAP_SECS * SAMPLE_RATE as f64).round() as usize;
    let desired_overlap_frames = ((OVERLAP_BARS as f64 * target_bar_secs) * SAMPLE_RATE as f64)
        .round() as usize;
    let b_available_44k =
        ((b_total_frames as f64 * SAMPLE_RATE as f64) / b.sample_rate as f64).floor() as usize;
    let overlap_frames = desired_overlap_frames
        .min(max_overlap_frames)
        .min(b_available_44k)
        .max(1);

    let loop_a_raw = build_looped_region(&raw_bar_a, OVERLAP_BARS, overlap_frames);
    let (mut loop_a, applied_tempo_ratio) = if (ratio - 1.0).abs() > 1e-4 {
        match stretch_with_rubberband(&loop_a_raw, ratio) {
            Ok(stretched) => (fit_stereo_frames(stretched, overlap_frames), Some(ratio)),
            Err(err) => {
                tracing::warn!(error = %err, ratio, "rubberband failed; falling back to unstretched loop");
                (fit_stereo_frames(loop_a_raw, overlap_frames), None)
            }
        }
    } else {
        (fit_stereo_frames(loop_a_raw, overlap_frames), Some(ratio))
    };

    // For OverlayQuietIntro start B strictly at frame 0 so the quiet intro isn't clipped.
    // For Crossfade, align gently near B's downbeat only when it sits inside the first bar.
    let b_start_src = if style == TransitionStyle::OverlayQuietIntro {
        0
    } else {
        let downbeat = b.analysis.downbeat_offset_secs;
        let max_lead_secs = (4.0 * 60.0 / bpm_b).min(2.0);
        if downbeat > 0.0 && downbeat < max_lead_secs {
            phrase_aligned_entry_frame(secs_to_frame(downbeat, b.sample_rate), b_total_frames)
        } else {
            0
        }
    };
    let b_need_src = ((overlap_frames as f64 * b.sample_rate as f64) / SAMPLE_RATE as f64)
        .round() as usize;
    let b_end_src = (b_start_src + b_need_src).min(b_total_frames);
    let b_slice = fit_stereo_frames(extract_stereo_44k(b, b_start_src, b_end_src), overlap_frames);

    // Rule 5: Bass swap EQ on A (< 200 Hz cut smoothly when B's kick enters).
    // Preserve A's bass when B has no kick so kickless/ambient intros don't create a low-end hole.
    if let Some(kick_frame) = detect_kick_onset(&b_slice, effective_bpm) {
        apply_bass_swap_on_a(&mut loop_a, kick_frame, overlap_frames);
    }

    // Rule 4: OverlayQuietIntro vs Crossfade.
    let mut transition_pcm = vec![0.0f32; overlap_frames * CHANNELS];
    for frame in 0..overlap_frames {
        let t = frame as f64 / overlap_frames.max(1) as f64;
        let (gain_a, gain_b) = match style {
            TransitionStyle::OverlayQuietIntro => {
                // B starts immediately at full gain; A stays full briefly, then fades out.
                let ga = if t < 0.35 {
                    1.0
                } else {
                    (((t - 0.35) / 0.65) * FRAC_PI_2).cos()
                };
                (ga as f32, 1.0f32)
            }
            TransitionStyle::Crossfade => {
                let angle = t * FRAC_PI_2;
                (angle.cos() as f32, angle.sin() as f32)
            }
            _ => unreachable!("handled above"),
        };
        let base = frame * CHANNELS;
        for ch in 0..CHANNELS {
            transition_pcm[base + ch] =
                sanitize_sample(loop_a[base + ch]) * gain_a + sanitize_sample(b_slice[base + ch]) * gain_b;
        }
    }

    // Rule 6: optional DJ voice ducking (unclamped) + master soft limiter.
    if let Some(clip) = dj_clip {
        if !clip.is_empty() {
            dj_slot::mix_with_ducking_unclamped(&mut transition_pcm, clip, SAMPLE_RATE, CHANNELS);
        }
    }
    soft_limit(&mut transition_pcm);

    Ok(TransitionPlan {
        style,
        applied_tempo_ratio,
        a_body_end_frame: a_exit_start_src,
        b_body_start_frame: b_end_src,
        transition_pcm,
        total_transition_frames: overlap_frames,
    })
}

/// Applies a smooth `tanh` knee soft limiter strictly bounded to `[-0.99, 0.99]`
/// while sanitizing any `NaN`/`Inf` samples to `0.0`.
pub fn soft_limit(samples: &mut [f32]) {
    for sample in samples {
        *sample = soft_limit_sample(*sample);
    }
}

#[inline]
fn soft_limit_sample(sample: f32) -> f32 {
    if !sample.is_finite() {
        return 0.0;
    }
    let abs = sample.abs();
    if abs <= LIMITER_THRESHOLD {
        return sample;
    }
    let headroom = LIMITER_CEILING - LIMITER_THRESHOLD;
    let shaped = LIMITER_THRESHOLD + headroom * ((abs - LIMITER_THRESHOLD) / headroom).tanh();
    shaped.min(LIMITER_CEILING).copysign(sample)
}

fn validate_buffer(buf: &TrackBuffer, label: &str) -> Result<(), EngineError> {
    if buf.sample_rate == 0 {
        return Err(EngineError::InvalidBuffer(format!(
            "track {label} has zero sample_rate"
        )));
    }
    if buf.channels == 0 {
        return Err(EngineError::InvalidBuffer(format!(
            "track {label} has zero channels"
        )));
    }
    if buf.samples.len() < buf.channels {
        return Err(EngineError::InvalidBuffer(format!(
            "track {label} has empty samples"
        )));
    }
    Ok(())
}

fn select_tempo_ratio(bpm_a: Option<f64>, bpm_b: Option<f64>) -> Option<f64> {
    let (Some(a), Some(b)) = (bpm_a, bpm_b) else {
        return None;
    };
    if !a.is_finite() || !b.is_finite() || a <= 0.0 || b <= 0.0 {
        return None;
    }

    let candidates = [b / a, (b * 2.0) / a, (b * 0.5) / a];
    let best = candidates
        .into_iter()
        .min_by(|x, y| (x - 1.0).abs().total_cmp(&(y - 1.0).abs()))?;

    if (best - 1.0).abs() <= MAX_TEMPO_DIFF_RATIO + 1e-9 {
        Some(best)
    } else {
        None
    }
}

fn find_last_active_frame(buf: &TrackBuffer) -> Option<usize> {
    let total_frames = buf.samples.len() / buf.channels;
    let mut end = total_frames;
    while end > 0 {
        let start = end.saturating_sub(ACTIVE_SCAN_BLOCK_FRAMES);
        let mut active = false;
        for frame in start..end {
            let base = frame * buf.channels;
            for ch in 0..buf.channels {
                if sanitize_sample(buf.samples[base + ch]).abs() >= ACTIVE_PEAK_THRESHOLD {
                    active = true;
                    break;
                }
            }
            if active {
                return Some(end);
            }
        }
        end = start;
    }
    None
}

fn resolve_exit_bar(a: &TrackBuffer, bar_secs: f64, a_dur: f64) -> Option<(f64, f64)> {
    if let (Some(start), Some(end)) = (a.analysis.best_exit_bar_start, a.analysis.best_exit_bar_end)
    {
        if start.is_finite() && end.is_finite() && start >= 0.0 && end > start && end <= a_dur {
            return Some((start, end));
        }
    }

    // Avoid slicing trailing dead silence / fade-out when earlier audio exists;
    // return None if the entire track is silent so caller falls back safely.
    let last_active = find_last_active_frame(a)?;
    let effective_dur = (last_active as f64 / a.sample_rate as f64).min(a_dur);

    let phrase_secs = 4.0 * bar_secs;
    let anchor = a.analysis.downbeat_offset_secs.rem_euclid(bar_secs);
    let target_start = (effective_dur - phrase_secs).max(0.0);
    let k = ((target_start - anchor) / bar_secs).floor().max(0.0);
    let start = (anchor + k * bar_secs).clamp(0.0, (effective_dur - bar_secs).max(0.0));
    let end = (start + bar_secs).min(effective_dur);
    if end > start {
        Some((start, end))
    } else if effective_dur > 0.0 {
        Some(((effective_dur - 2.0).max(0.0), effective_dur))
    } else {
        None
    }
}

fn phrase_aligned_entry_frame(downbeat_frame: usize, total_frames: usize) -> usize {
    downbeat_frame.min(total_frames.saturating_sub(1))
}

fn secs_to_frame(secs: f64, sample_rate: u32) -> usize {
    if !secs.is_finite() || secs <= 0.0 {
        return 0;
    }
    (secs * sample_rate as f64).round() as usize
}

fn extract_stereo_44k(buf: &TrackBuffer, start_frame: usize, end_frame: usize) -> Vec<f32> {
    let total_frames = buf.samples.len() / buf.channels;
    let s = start_frame.min(total_frames);
    let e = end_frame.clamp(s, total_frames);
    if e <= s {
        return Vec::new();
    }

    let mut stereo = Vec::with_capacity((e - s) * CHANNELS);
    for f in s..e {
        let base = f * buf.channels;
        let left = sanitize_sample(buf.samples[base]);
        let right = if buf.channels >= 2 {
            sanitize_sample(buf.samples[base + 1])
        } else {
            left
        };
        stereo.push(left);
        stereo.push(right);
    }

    if buf.sample_rate != SAMPLE_RATE {
        resample_stereo_linear(&stereo, buf.sample_rate, SAMPLE_RATE)
    } else {
        stereo
    }
}

fn build_looped_region(bar_pcm: &[f32], repeats: usize, min_frames: usize) -> Vec<f32> {
    let bar_frames = bar_pcm.len() / CHANNELS;
    if bar_frames == 0 {
        return Vec::new();
    }
    let needed_repeats = repeats.max(min_frames.div_ceil(bar_frames)).max(1);
    let fade_frames = (0.002 * SAMPLE_RATE as f64).round() as usize;
    let fade = fade_frames.min(bar_frames / 8);

    let mut out = Vec::with_capacity(bar_frames * needed_repeats * CHANNELS);
    for _ in 0..needed_repeats {
        for f in 0..bar_frames {
            let mut g = 1.0f32;
            if fade > 0 {
                if f < fade {
                    g = f as f32 / fade as f32;
                } else if f + fade >= bar_frames {
                    g = (bar_frames - 1 - f) as f32 / fade as f32;
                }
            }
            let base = f * CHANNELS;
            out.push(sanitize_sample(bar_pcm[base]) * g);
            out.push(sanitize_sample(bar_pcm[base + 1]) * g);
        }
    }
    out
}

fn fit_stereo_frames(mut pcm: Vec<f32>, target_frames: usize) -> Vec<f32> {
    let target_len = target_frames * CHANNELS;
    if pcm.len() > target_len {
        pcm.truncate(target_len);
    } else if pcm.len() < target_len {
        pcm.resize(target_len, 0.0);
    }
    pcm
}

fn detect_kick_onset(b_stereo: &[f32], bpm: f64) -> Option<usize> {
    let frames = b_stereo.len() / CHANNELS;
    if frames == 0 {
        return None;
    }
    let beat_frames = ((60.0 / bpm.max(40.0)) * SAMPLE_RATE as f64).round() as usize;
    let scan_frames = (beat_frames * 2).min(frames).min((1.5 * SAMPLE_RATE as f64) as usize);
    let hop = (SAMPLE_RATE as usize / 100).max(1);
    let hops = scan_frames / hop;
    if hops == 0 {
        return None;
    }

    let mut lp = Biquad::butterworth_lowpass(180.0, SAMPLE_RATE as f64);
    let mut energies = Vec::with_capacity(hops);
    let mut peak = 0.0f64;

    for h in 0..hops {
        let start = h * hop;
        let mut sum = 0.0f64;
        for f in start..start + hop {
            let m = 0.5 * (b_stereo[f * 2] as f64 + b_stereo[f * 2 + 1] as f64);
            let l = lp.process(m);
            sum += l * l;
        }
        let rms = (sum / hop as f64).sqrt();
        if rms > peak {
            peak = rms;
        }
        energies.push(rms);
    }

    if peak < 0.02 {
        return None;
    }

    let threshold = peak * 0.30;
    energies
        .iter()
        .enumerate()
        .find(|(_, &e)| e >= threshold)
        .map(|(idx, _)| (idx * hop).min(frames / 2))
}

fn apply_bass_swap_on_a(loop_a: &mut [f32], kick_frame: usize, overlap_frames: usize) {
    let sr = SAMPLE_RATE as f64;
    // 4th-order Linkwitz-Riley (two cascaded 2nd-order Butterworth stages) at 200 Hz.
    let mut lpf1 = [
        Biquad::butterworth_lowpass(CROSSOVER_HZ, sr),
        Biquad::butterworth_lowpass(CROSSOVER_HZ, sr),
    ];
    let mut lpf2 = [
        Biquad::butterworth_lowpass(CROSSOVER_HZ, sr),
        Biquad::butterworth_lowpass(CROSSOVER_HZ, sr),
    ];
    let mut hpf1 = [
        Biquad::butterworth_highpass(CROSSOVER_HZ, sr),
        Biquad::butterworth_highpass(CROSSOVER_HZ, sr),
    ];
    let mut hpf2 = [
        Biquad::butterworth_highpass(CROSSOVER_HZ, sr),
        Biquad::butterworth_highpass(CROSSOVER_HZ, sr),
    ];

    let ramp_frames = ((0.150 * sr).round() as usize)
        .max(1)
        .min(overlap_frames / 4 + 1);
    let max_start = overlap_frames.saturating_sub(ramp_frames).min((overlap_frames * 40) / 100);
    let swap_start = kick_frame.min(max_start);

    for frame in 0..overlap_frames {
        let low_gain = if frame <= swap_start {
            1.0
        } else if frame >= swap_start + ramp_frames {
            0.0
        } else {
            1.0 - ((frame - swap_start) as f64 / ramp_frames as f64)
        };
        let base = frame * CHANNELS;
        for ch in 0..CHANNELS {
            let x = sanitize_sample(loop_a[base + ch]) as f64;
            let low = lpf2[ch].process(lpf1[ch].process(x));
            let high = hpf2[ch].process(hpf1[ch].process(x));
            loop_a[base + ch] = (low * low_gain + high) as f32;
        }
    }
}

fn render_echo_out_drop(
    a: &TrackBuffer,
    b: &TrackBuffer,
    dj_clip: Option<&[f32]>,
) -> TransitionPlan {
    let a_total_frames = a.samples.len() / a.channels;
    let b_total_frames = b.samples.len() / b.channels;

    let tail_secs = a
        .analysis
        .bpm
        .filter(|b| *b > 0.0 && b.is_finite())
        .map(|bpm| (4.0 * 60.0 / bpm).clamp(1.5, 4.0))
        .unwrap_or(2.5);
    let Some(effective_end_frame) = find_last_active_frame(a) else {
        return render_short_fallback(a, b, dj_clip);
    };
    let tail_end_frame = effective_end_frame.min(a_total_frames);
    let a_tail_src = secs_to_frame(tail_secs, a.sample_rate).min(tail_end_frame);
    let a_body_end_frame = tail_end_frame.saturating_sub(a_tail_src);
    let a_tail_44k = extract_stereo_44k(a, a_body_end_frame, tail_end_frame);
    let tail_frames = a_tail_44k.len() / CHANNELS;
    let decay_frames = (1.5 * SAMPLE_RATE as f64).round() as usize;
    let echo_total_frames = tail_frames + decay_frames;

    let delay_secs = a
        .analysis
        .bpm
        .filter(|b| *b > 0.0 && b.is_finite())
        .map(|bpm| (0.375 * 60.0 / bpm).clamp(0.18, 0.55))
        .unwrap_or(0.35);
    let delay_frames = ((delay_secs * SAMPLE_RATE as f64).round() as usize).max(1);
    let mut delay_buf = vec![0.0f32; delay_frames * CHANNELS];
    let mut delay_pos = 0usize;

    let sr = SAMPLE_RATE as f64;
    let mut hpf = [
        Biquad::butterworth_highpass(120.0, sr),
        Biquad::butterworth_highpass(120.0, sr),
    ];

    // Append a short full-level drop of B immediately after the echo-out finishes.
    let drop_secs = 0.25;
    let b_drop_src = secs_to_frame(drop_secs, b.sample_rate).min(b_total_frames);
    let b_drop_44k = extract_stereo_44k(b, 0, b_drop_src);
    let drop_frames = b_drop_44k.len() / CHANNELS;

    let total_frames = echo_total_frames + drop_frames;
    let mut transition_pcm = Vec::with_capacity(total_frames * CHANNELS);

    for frame in 0..echo_total_frames {
        let progress = frame as f64 / echo_total_frames.max(1) as f64;
        // Update sweeping HPF every 64 frames to keep CPU load tiny.
        if frame % 64 == 0 {
            let cutoff = 120.0 * (4000.0_f64 / 120.0).powf(progress);
            hpf[0].set_highpass_coeffs(cutoff, sr);
            hpf[1].set_highpass_coeffs(cutoff, sr);
        }

        let wet = (0.65 * progress) as f32;
        let out_gain = (1.0 - progress.powf(1.4)).max(0.0) as f32;
        let feedback = 0.55f32;
        let dbase = delay_pos * CHANNELS;

        for ch in 0..CHANNELS {
            let dry = if frame < tail_frames {
                sanitize_sample(a_tail_44k[frame * CHANNELS + ch])
            } else {
                0.0
            };
            let delayed = delay_buf[dbase + ch];
            let mixed = dry + delayed * wet;
            delay_buf[dbase + ch] = (dry + delayed * feedback).clamp(-2.0, 2.0);
            let filtered = hpf[ch].process(mixed as f64) as f32;
            transition_pcm.push(filtered * out_gain);
        }
        delay_pos = (delay_pos + 1) % delay_frames;
    }

    transition_pcm.extend_from_slice(&b_drop_44k);

    if let Some(clip) = dj_clip {
        if !clip.is_empty() {
            dj_slot::mix_with_ducking_unclamped(&mut transition_pcm, clip, SAMPLE_RATE, CHANNELS);
        }
    }
    soft_limit(&mut transition_pcm);

    TransitionPlan {
        style: TransitionStyle::EchoOutDrop,
        applied_tempo_ratio: None,
        a_body_end_frame,
        b_body_start_frame: b_drop_src,
        total_transition_frames: transition_pcm.len() / CHANNELS,
        transition_pcm,
    }
}

fn render_short_fallback(
    a: &TrackBuffer,
    b: &TrackBuffer,
    dj_clip: Option<&[f32]>,
) -> TransitionPlan {
    let a_total_frames = a.samples.len() / a.channels;
    let b_total_frames = b.samples.len() / b.channels;

    let a_dur = a_total_frames as f64 / a.sample_rate as f64;
    let b_dur = b_total_frames as f64 / b.sample_rate as f64;
    let fade_secs = SHORT_FALLBACK_SECS.min(a_dur * 0.5).min(b_dur * 0.5);

    let a_tail_src = secs_to_frame(fade_secs, a.sample_rate).clamp(1, a_total_frames);
    let b_head_src = secs_to_frame(fade_secs, b.sample_rate).clamp(1, b_total_frames);
    let a_body_end_frame = a_total_frames.saturating_sub(a_tail_src);

    let a_slice = extract_stereo_44k(a, a_body_end_frame, a_total_frames);
    let b_slice = extract_stereo_44k(b, 0, b_head_src);
    let frames = (a_slice.len() / CHANNELS)
        .max(b_slice.len() / CHANNELS)
        .max(1);
    let a_fit = fit_stereo_frames(a_slice, frames);
    let b_fit = fit_stereo_frames(b_slice, frames);

    let mut transition_pcm = vec![0.0f32; frames * CHANNELS];
    for frame in 0..frames {
        let angle = (frame as f64 / frames.max(1) as f64) * FRAC_PI_2;
        let ga = angle.cos() as f32;
        let gb = angle.sin() as f32;
        let base = frame * CHANNELS;
        for ch in 0..CHANNELS {
            transition_pcm[base + ch] = a_fit[base + ch] * ga + b_fit[base + ch] * gb;
        }
    }

    if let Some(clip) = dj_clip {
        if !clip.is_empty() {
            dj_slot::mix_with_ducking_unclamped(&mut transition_pcm, clip, SAMPLE_RATE, CHANNELS);
        }
    }
    soft_limit(&mut transition_pcm);

    TransitionPlan {
        style: TransitionStyle::ShortFallback,
        applied_tempo_ratio: None,
        a_body_end_frame,
        b_body_start_frame: b_head_src,
        transition_pcm,
        total_transition_frames: frames,
    }
}

struct TempFileGuard(PathBuf);

impl TempFileGuard {
    fn new(label: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let seq = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "spotify_radio_rb_{}_{}_{}_{}.wav",
            label,
            std::process::id(),
            nanos,
            seq
        ));
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn stretch_with_rubberband(input_stereo: &[f32], tempo_ratio: f64) -> Result<Vec<f32>, EngineError> {
    let in_guard = TempFileGuard::new("in");
    let out_guard = TempFileGuard::new("out");
    write_wav_f32(in_guard.path(), input_stereo, SAMPLE_RATE, CHANNELS as u16)?;

    let ratio_arg = format!("{tempo_ratio:.6}");
    let mut child = Command::new("rubberband")
        .args(["-q", "-T", &ratio_arg])
        .arg(in_guard.path())
        .arg(out_guard.path())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()?;

    let stderr_handle = child.stderr.take().map(drain_capped_stderr);
    let status = wait_child_with_timeout(&mut child, RUBBERBAND_TIMEOUT)?;
    let stderr = stderr_handle
        .and_then(|h| h.join().ok())
        .unwrap_or_default();

    let Some(exit_status) = status else {
        return Err(EngineError::Tool(format!(
            "rubberband timed out after {}s",
            RUBBERBAND_TIMEOUT.as_secs()
        )));
    };

    if !exit_status.success() {
        return Err(EngineError::Tool(format!(
            "rubberband exited with {exit_status}: {stderr}"
        )));
    }

    read_wav_stereo_f32(out_guard.path())
}

fn write_wav_f32(
    path: &Path,
    samples: &[f32],
    sample_rate: u32,
    channels: u16,
) -> Result<(), EngineError> {
    let data_bytes = (samples.len() * 4) as u32;
    let byte_rate = sample_rate * u32::from(channels) * 4;
    let block_align = channels * 4;

    let mut buf = Vec::with_capacity(44 + data_bytes as usize);
    buf.extend_from_slice(b"RIFF");
    buf.extend_from_slice(&(36 + data_bytes).to_le_bytes());
    buf.extend_from_slice(b"WAVE");
    buf.extend_from_slice(b"fmt ");
    buf.extend_from_slice(&16u32.to_le_bytes());
    buf.extend_from_slice(&3u16.to_le_bytes()); // IEEE float
    buf.extend_from_slice(&channels.to_le_bytes());
    buf.extend_from_slice(&sample_rate.to_le_bytes());
    buf.extend_from_slice(&byte_rate.to_le_bytes());
    buf.extend_from_slice(&block_align.to_le_bytes());
    buf.extend_from_slice(&32u16.to_le_bytes());
    buf.extend_from_slice(b"data");
    buf.extend_from_slice(&data_bytes.to_le_bytes());
    for &s in samples {
        buf.extend_from_slice(&sanitize_sample(s).to_le_bytes());
    }
    std::fs::write(path, buf)?;
    Ok(())
}

fn read_wav_stereo_f32(path: &Path) -> Result<Vec<f32>, EngineError> {
    let bytes = std::fs::read(path)?;
    if bytes.len() < 44 || &bytes[0..4] != b"RIFF" || &bytes[8..12] != b"WAVE" {
        return Err(EngineError::Tool("rubberband produced invalid WAV".to_string()));
    }

    let mut pos = 12usize;
    let mut audio_format = 0u16;
    let mut channels = 0u16;
    let mut sample_rate = 0u32;
    let mut bits_per_sample = 0u16;
    let mut data_slice: Option<&[u8]> = None;

    while pos + 8 <= bytes.len() {
        let id = &bytes[pos..pos + 4];
        let size = u32::from_le_bytes([
            bytes[pos + 4],
            bytes[pos + 5],
            bytes[pos + 6],
            bytes[pos + 7],
        ]) as usize;
        pos += 8;
        if pos + size > bytes.len() {
            break;
        }
        let chunk = &bytes[pos..pos + size];
        if id == b"fmt " && size >= 16 {
            audio_format = u16::from_le_bytes([chunk[0], chunk[1]]);
            channels = u16::from_le_bytes([chunk[2], chunk[3]]);
            sample_rate = u32::from_le_bytes([chunk[4], chunk[5], chunk[6], chunk[7]]);
            bits_per_sample = u16::from_le_bytes([chunk[14], chunk[15]]);
        } else if id == b"data" {
            data_slice = Some(chunk);
        }
        pos += size + (size & 1);
    }

    let data = data_slice
        .ok_or_else(|| EngineError::Tool("rubberband WAV missing data chunk".to_string()))?;
    if channels == 0 || sample_rate == 0 {
        return Err(EngineError::Tool("rubberband WAV missing fmt chunk".to_string()));
    }

    let ch = usize::from(channels);
    let raw_samples: Vec<f32> = match (audio_format, bits_per_sample) {
        (3, 32) => data
            .as_chunks::<4>()
            .0
            .iter()
            .map(|&c| sanitize_sample(f32::from_le_bytes(c)))
            .collect(),
        (1, 16) => data
            .as_chunks::<2>()
            .0
            .iter()
            .map(|&c| i16::from_le_bytes(c) as f32 / i16::MAX as f32)
            .collect(),
        (1, 24) => data
            .as_chunks::<3>()
            .0
            .iter()
            .map(|&c| {
                let raw = ((c[2] as i32) << 24) | ((c[1] as i32) << 16) | ((c[0] as i32) << 8);
                (raw >> 8) as f32 / 8_388_607.0
            })
            .collect(),
        _ => {
            return Err(EngineError::Tool(format!(
                "unsupported rubberband WAV format {audio_format}/{bits_per_sample}-bit"
            )));
        }
    };

    let frames = raw_samples.len() / ch;
    let mut stereo = Vec::with_capacity(frames * CHANNELS);
    for f in 0..frames {
        let base = f * ch;
        let l = raw_samples[base];
        let r = if ch >= 2 { raw_samples[base + 1] } else { l };
        stereo.push(l);
        stereo.push(r);
    }

    if sample_rate != SAMPLE_RATE {
        Ok(resample_stereo_linear(&stereo, sample_rate, SAMPLE_RATE))
    } else {
        Ok(stereo)
    }
}
