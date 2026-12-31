use std::f64::consts::PI;
use std::fs::File;
use std::io::Read;
use std::path::Path;
use std::process::{Command, Stdio};
use std::thread;
use std::time::Duration;

use symphonia::core::audio::SampleBuffer;
use symphonia::core::codecs::{DecoderOptions, CODEC_TYPE_NULL};
use symphonia::core::errors::Error as SymphoniaError;
use symphonia::core::formats::FormatOptions;
use symphonia::core::io::MediaSourceStream;
use symphonia::core::meta::MetadataOptions;
use symphonia::core::probe::Hint;

use super::{
    drain_capped_stderr, sanitize_sample, wait_child_with_timeout, AudioAnalysis, Biquad,
    EngineError, TrackBuffer, CHANNELS, SAMPLE_RATE,
};

const FFMPEG_TIMEOUT: Duration = Duration::from_secs(30);
const LUFS_FLOOR: f64 = -70.0;
const ABSOLUTE_GATE_LUFS: f64 = -70.0;
const RELATIVE_GATE_OFFSET_LU: f64 = 10.0;
const MIN_EXIT_TRACK_SECS: f64 = 32.0;
const EXIT_WINDOW_SECS: f64 = 32.0;
const MAX_BPM_SCAN_SECS: f64 = 120.0;
const MIN_BPM: f64 = 58.0;
const MAX_BPM: f64 = 190.0;
const CHROMA_WINDOW_SIZE: usize = 4096;
const CHROMA_NUM_WINDOWS: usize = 16;
const MIN_KEY_CORRELATION: f64 = 0.58;

// Standard Krumhansl-Schmuckler tonal hierarchy profiles (C .. B).
const KS_MAJOR: [f64; 12] = [
    6.35, 2.23, 3.48, 2.33, 4.38, 4.09, 2.52, 5.19, 2.39, 3.66, 2.29, 2.88,
];
const KS_MINOR: [f64; 12] = [
    6.33, 2.68, 3.52, 5.38, 2.60, 3.53, 2.54, 4.75, 3.98, 2.69, 3.34, 3.17,
];

// Camelot wheel codes indexed by pitch class (C=0 .. B=11).
const CAMELOT_MAJOR: [&str; 12] = [
    "8B", "3B", "10B", "5B", "12B", "7B", "2B", "9B", "4B", "11B", "6B", "1B",
];
const CAMELOT_MINOR: [&str; 12] = [
    "5A", "12A", "7A", "2A", "9A", "4A", "11A", "6A", "1A", "8A", "3A", "10A",
];

/// Decodes `path` to interleaved stereo `f32` at [`SAMPLE_RATE`] and returns its full [`AudioAnalysis`].
pub fn analyze_pcm(path: &Path) -> Result<AudioAnalysis, EngineError> {
    let buffer = decode_to_track_buffer(path)?;
    Ok(buffer.analysis)
}

/// Decodes `path` via `symphonia` (with `ffmpeg` fallback) into stereo `f32` PCM at [`SAMPLE_RATE`].
pub fn decode_to_track_buffer(path: &Path) -> Result<TrackBuffer, EngineError> {
    if !path.exists() {
        return Err(EngineError::Io(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("audio file not found: {}", path.display()),
        )));
    }

    let decoded = decode_with_symphonia(path).or_else(|sym_err| {
        tracing::debug!(error = %sym_err, path = %path.display(), "symphonia decode failed; trying ffmpeg fallback");
        decode_with_ffmpeg(path).map_err(|ff_err| {
            EngineError::Decode(format!("symphonia: {sym_err}; ffmpeg: {ff_err}"))
        })
    })?;

    if decoded.is_empty() {
        return Err(EngineError::Decode(format!(
            "decoded audio is empty: {}",
            path.display()
        )));
    }

    let analysis = analyze_samples(&decoded, SAMPLE_RATE, CHANNELS);
    Ok(TrackBuffer {
        sample_rate: SAMPLE_RATE,
        channels: CHANNELS,
        samples: decoded,
        analysis,
    })
}

/// Analyzes interleaved `f32` PCM samples for BPM, downbeat, Camelot key, LUFS, and best exit bar.
pub fn analyze_samples(samples: &[f32], sample_rate: u32, channels: usize) -> AudioAnalysis {
    if samples.is_empty() || sample_rate == 0 || channels == 0 {
        return AudioAnalysis {
            bpm: None,
            downbeat_offset_secs: 0.0,
            key_camelot: None,
            duration_secs: 0.0,
            best_exit_bar_start: None,
            best_exit_bar_end: None,
            intro_lufs: LUFS_FLOOR,
            global_lufs: LUFS_FLOOR,
        };
    }

    let total_frames = samples.len() / channels;
    let duration_secs = total_frames as f64 / sample_rate as f64;
    if total_frames == 0 {
        return AudioAnalysis {
            bpm: None,
            downbeat_offset_secs: 0.0,
            key_camelot: None,
            duration_secs: 0.0,
            best_exit_bar_start: None,
            best_exit_bar_end: None,
            intro_lufs: LUFS_FLOOR,
            global_lufs: LUFS_FLOOR,
        };
    }

    let (bpm, downbeat_offset_secs) = detect_bpm_and_downbeat(samples, sample_rate, channels);
    let key_camelot = detect_camelot_key(samples, sample_rate, channels);

    let intro_secs = match bpm {
        Some(b) if b > 0.0 => (8.0 * 4.0 * 60.0 / b).min(duration_secs),
        _ => 16.0_f64.min(duration_secs),
    };
    let intro_frames = ((intro_secs * sample_rate as f64).round() as usize).clamp(1, total_frames);
    let intro_lufs = measure_lufs(&samples[..intro_frames * channels], sample_rate, channels);
    let global_lufs = measure_lufs(&samples[..total_frames * channels], sample_rate, channels);

    let (best_exit_bar_start, best_exit_bar_end) = match bpm {
        Some(b) if b > 0.0 && duration_secs >= MIN_EXIT_TRACK_SECS => {
            find_best_exit_bar(samples, sample_rate, channels, b, downbeat_offset_secs)
        }
        _ => (None, None),
    };

    AudioAnalysis {
        bpm,
        downbeat_offset_secs,
        key_camelot,
        duration_secs,
        best_exit_bar_start,
        best_exit_bar_end,
        intro_lufs,
        global_lufs,
    }
}

fn decode_with_symphonia(path: &Path) -> Result<Vec<f32>, EngineError> {
    let file = File::open(path)?;
    let mss = MediaSourceStream::new(Box::new(file), Default::default());

    let mut hint = Hint::new();
    if let Some(ext) = path.extension().and_then(|e| e.to_str()) {
        hint.with_extension(ext);
    }

    let probed = symphonia::default::get_probe()
        .format(
            &hint,
            mss,
            &FormatOptions::default(),
            &MetadataOptions::default(),
        )
        .map_err(|e| EngineError::Decode(e.to_string()))?;

    let mut format = probed.format;
    let track = format
        .tracks()
        .iter()
        .find(|t| t.codec_params.codec != CODEC_TYPE_NULL)
        .ok_or_else(|| EngineError::Decode("no supported audio track found".to_string()))?;
    let track_id = track.id;

    let mut decoder = symphonia::default::get_codecs()
        .make(&track.codec_params, &DecoderOptions::default())
        .map_err(|e| EngineError::Decode(e.to_string()))?;

    let mut sample_buf: Option<SampleBuffer<f32>> = None;
    let mut stereo_out: Vec<f32> = Vec::new();
    let mut src_rate = track.codec_params.sample_rate.unwrap_or(SAMPLE_RATE);

    loop {
        let packet = match format.next_packet() {
            Ok(p) => p,
            Err(SymphoniaError::IoError(err))
                if err.kind() == std::io::ErrorKind::UnexpectedEof =>
            {
                break;
            }
            Err(SymphoniaError::ResetRequired) => continue,
            Err(e) => return Err(EngineError::Decode(e.to_string())),
        };
        if packet.track_id() != track_id {
            continue;
        }

        let decoded = match decoder.decode(&packet) {
            Ok(d) => d,
            Err(SymphoniaError::DecodeError(_)) => continue,
            Err(SymphoniaError::IoError(err))
                if err.kind() == std::io::ErrorKind::UnexpectedEof =>
            {
                break;
            }
            Err(e) => return Err(EngineError::Decode(e.to_string())),
        };

        let spec = *decoded.spec();
        src_rate = spec.rate;
        let ch = spec.channels.count().max(1);
        let frames = decoded.frames();
        if frames == 0 {
            continue;
        }

        let needed_samples = frames * ch;
        let needs_alloc = sample_buf
            .as_ref()
            .is_none_or(|b| b.capacity() < needed_samples);
        if needs_alloc {
            sample_buf = Some(SampleBuffer::<f32>::new(decoded.capacity() as u64, spec));
        }
        let buf = sample_buf.as_mut().expect("sample buffer allocated");
        buf.copy_interleaved_ref(decoded);
        let data = buf.samples();

        stereo_out.reserve(frames * CHANNELS);
        for f in 0..frames {
            let base = f * ch;
            let left = sanitize_sample(data[base]);
            let right = if ch >= 2 {
                sanitize_sample(data[base + 1])
            } else {
                left
            };
            stereo_out.push(left);
            stereo_out.push(right);
        }
    }

    if src_rate != SAMPLE_RATE && src_rate > 0 {
        Ok(resample_stereo_linear(&stereo_out, src_rate, SAMPLE_RATE))
    } else {
        Ok(stereo_out)
    }
}

fn decode_with_ffmpeg(path: &Path) -> Result<Vec<f32>, EngineError> {
    let mut child = Command::new("ffmpeg")
        .args(["-v", "error", "-nostdin", "-i"])
        .arg(path)
        .args([
            "-f",
            "f32le",
            "-acodec",
            "pcm_f32le",
            "-ar",
            &SAMPLE_RATE.to_string(),
            "-ac",
            &CHANNELS.to_string(),
            "pipe:1",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;

    let mut stdout = child
        .stdout
        .take()
        .ok_or_else(|| EngineError::Decode("failed to capture ffmpeg stdout".to_string()))?;
    let stderr_handle = child.stderr.take().map(drain_capped_stderr);

    // Stream raw f32le bytes directly into Vec<f32> (carrying partial 4-byte frames across reads)
    // to avoid holding both the raw byte stdout and decoded float buffer in RAM on e2-micro.
    let stdout_handle = thread::spawn(move || -> Result<Vec<f32>, std::io::Error> {
        let mut out = Vec::new();
        let mut buf = [0u8; 16 * 1024];
        let mut rem = [0u8; 4];
        let mut rem_len = 0usize;

        loop {
            let n = stdout.read(&mut buf)?;
            if n == 0 {
                break;
            }
            let mut offset = 0usize;
            if rem_len > 0 {
                let take = (4 - rem_len).min(n);
                rem[rem_len..rem_len + take].copy_from_slice(&buf[..take]);
                rem_len += take;
                offset = take;
                if rem_len == 4 {
                    out.push(sanitize_sample(f32::from_le_bytes(rem)));
                    rem_len = 0;
                }
            }
            let (chunks, tail) = buf[offset..n].as_chunks::<4>();
            out.reserve(chunks.len());
            for &chunk in chunks {
                out.push(sanitize_sample(f32::from_le_bytes(chunk)));
            }
            if !tail.is_empty() {
                rem[..tail.len()].copy_from_slice(tail);
                rem_len = tail.len();
            }
        }
        let aligned_len = out.len() - (out.len() % CHANNELS);
        out.truncate(aligned_len);
        Ok(out)
    });

    let status = wait_child_with_timeout(&mut child, FFMPEG_TIMEOUT)?;
    let decoded = stdout_handle
        .join()
        .map_err(|_| EngineError::Decode("ffmpeg stdout reader panicked".to_string()))?;
    let stderr = stderr_handle
        .and_then(|h| h.join().ok())
        .unwrap_or_default();

    let Some(exit_status) = status else {
        return Err(EngineError::Decode(format!(
            "ffmpeg timed out after {}s",
            FFMPEG_TIMEOUT.as_secs()
        )));
    };

    if !exit_status.success() {
        return Err(EngineError::Decode(format!(
            "ffmpeg exited with {exit_status}: {stderr}"
        )));
    }

    let out = decoded?;
    if out.len() < CHANNELS {
        return Err(EngineError::Decode("ffmpeg returned empty PCM".to_string()));
    }
    Ok(out)
}

pub(crate) fn resample_stereo_linear(input: &[f32], src_rate: u32, dst_rate: u32) -> Vec<f32> {
    if src_rate == dst_rate || input.is_empty() || src_rate == 0 || dst_rate == 0 {
        return input.to_vec();
    }
    let in_frames = input.len() / CHANNELS;
    if in_frames <= 1 {
        return input.to_vec();
    }
    let ratio = dst_rate as f64 / src_rate as f64;
    let out_frames = ((in_frames as f64 * ratio).round() as usize).max(1);
    let mut out = Vec::with_capacity(out_frames * CHANNELS);

    for i in 0..out_frames {
        let pos = i as f64 / ratio;
        let idx = (pos.floor() as usize).min(in_frames - 1);
        let next = (idx + 1).min(in_frames - 1);
        let frac = (pos - idx as f64) as f32;
        for ch in 0..CHANNELS {
            let a = sanitize_sample(input[idx * CHANNELS + ch]);
            let b = sanitize_sample(input[next * CHANNELS + ch]);
            out.push(a + (b - a) * frac);
        }
    }
    out
}

fn k_weighting_filters(sample_rate: f64) -> (Biquad, Biquad) {
    // Stage 1: ITU-R BS.1770 high-shelf pre-filter.
    let f0_shelf = 1_681.974_450_955_533;
    let gain_db = 3.999_843_853_973_347;
    let q_shelf = 0.707_175_236_955_419_6;
    let vh = 10.0_f64.powf(gain_db / 20.0);
    let vb = vh.powf(0.499_666_774_154_541_6);
    let k1 = (PI * f0_shelf / sample_rate).tan();
    let k1_sq = k1 * k1;
    let a0_1 = 1.0 + k1 / q_shelf + k1_sq;
    let shelf = Biquad::new(
        (vh + vb * k1 / q_shelf + k1_sq) / a0_1,
        2.0 * (k1_sq - vh) / a0_1,
        (vh - vb * k1 / q_shelf + k1_sq) / a0_1,
        2.0 * (k1_sq - 1.0) / a0_1,
        (1.0 - k1 / q_shelf + k1_sq) / a0_1,
    );

    // Stage 2: RLB high-pass filter.
    let f0_hp = 38.135_470_876_024_44;
    let q_hp = 0.500_327_037_323_877_3;
    let k2 = (PI * f0_hp / sample_rate).tan();
    let k2_sq = k2 * k2;
    let a0_2 = 1.0 + k2 / q_hp + k2_sq;
    let rlb = Biquad::new(
        1.0 / a0_2,
        -2.0 / a0_2,
        1.0 / a0_2,
        2.0 * (k2_sq - 1.0) / a0_2,
        (1.0 - k2 / q_hp + k2_sq) / a0_2,
    );

    (shelf, rlb)
}

/// Computes integrated EBU R128 / ITU-R BS.1770 LUFS using pure-Rust K-weighting and gating.
pub(crate) fn measure_lufs(samples: &[f32], sample_rate: u32, channels: usize) -> f64 {
    if samples.is_empty() || sample_rate == 0 || channels == 0 {
        return LUFS_FLOOR;
    }
    let total_frames = samples.len() / channels;
    if total_frames == 0 {
        return LUFS_FLOOR;
    }

    let ch_count = channels.min(2);
    let (shelf_tmpl, rlb_tmpl) = k_weighting_filters(sample_rate as f64);
    let mut shelves = [shelf_tmpl; 2];
    let mut rlbs = [rlb_tmpl; 2];

    let block_frames = (0.400 * sample_rate as f64).round() as usize;
    let hop_frames = (0.100 * sample_rate as f64).round().max(1.0) as usize;

    if total_frames < block_frames {
        let mut energy = 0.0f64;
        for f in 0..total_frames {
            let base = f * channels;
            for ch in 0..ch_count {
                let x = sanitize_sample(samples[base + ch]) as f64;
                let y = rlbs[ch].process(shelves[ch].process(x));
                energy += y * y;
            }
        }
        let mean_sq = energy / total_frames as f64;
        if mean_sq <= 1e-12 {
            return LUFS_FLOOR;
        }
        return (-0.691 + 10.0 * mean_sq.log10()).max(LUFS_FLOOR);
    }

    // Store per-hop mean-square sums so 400 ms overlapping blocks cost O(frames).
    let mut hop_sums = Vec::with_capacity(total_frames / hop_frames + 1);
    let mut frame_idx = 0usize;
    while frame_idx < total_frames {
        let end = (frame_idx + hop_frames).min(total_frames);
        let mut sum = 0.0f64;
        for f in frame_idx..end {
            let base = f * channels;
            for ch in 0..ch_count {
                let x = sanitize_sample(samples[base + ch]) as f64;
                let y = rlbs[ch].process(shelves[ch].process(x));
                sum += y * y;
            }
        }
        hop_sums.push((sum, end - frame_idx));
        frame_idx = end;
    }

    let hops_per_block = (block_frames / hop_frames).max(1);
    if hop_sums.len() < hops_per_block {
        return LUFS_FLOOR;
    }

    let mut block_powers = Vec::with_capacity(hop_sums.len() - hops_per_block + 1);
    for i in 0..=hop_sums.len() - hops_per_block {
        let mut s = 0.0f64;
        let mut n = 0usize;
        for &(hs, hn) in &hop_sums[i..i + hops_per_block] {
            s += hs;
            n += hn;
        }
        if n == 0 {
            continue;
        }
        let mean_sq = s / n as f64;
        let loudness = if mean_sq > 1e-12 {
            -0.691 + 10.0 * mean_sq.log10()
        } else {
            LUFS_FLOOR
        };
        if loudness > ABSOLUTE_GATE_LUFS {
            block_powers.push(mean_sq);
        }
    }

    if block_powers.is_empty() {
        return LUFS_FLOOR;
    }

    let ungated_mean = block_powers.iter().sum::<f64>() / block_powers.len() as f64;
    let relative_gate_lufs = -0.691 + 10.0 * ungated_mean.log10() - RELATIVE_GATE_OFFSET_LU;
    let relative_gate_power = 10.0_f64.powf((relative_gate_lufs + 0.691) / 10.0);

    let mut gated_sum = 0.0f64;
    let mut gated_count = 0usize;
    for &p in &block_powers {
        if p > relative_gate_power {
            gated_sum += p;
            gated_count += 1;
        }
    }

    let final_power = if gated_count > 0 {
        gated_sum / gated_count as f64
    } else {
        ungated_mean
    };
    if final_power <= 1e-12 {
        LUFS_FLOOR
    } else {
        (-0.691 + 10.0 * final_power.log10()).max(LUFS_FLOOR)
    }
}

fn mono_at(samples: &[f32], frame: usize, channels: usize) -> f64 {
    let base = frame * channels;
    let mut sum = 0.0f64;
    for ch in 0..channels {
        sum += sanitize_sample(samples[base + ch]) as f64;
    }
    sum / channels as f64
}

fn detect_bpm_and_downbeat(samples: &[f32], sample_rate: u32, channels: usize) -> (Option<f64>, f64) {
    let total_frames = samples.len() / channels;
    let max_frames = ((MAX_BPM_SCAN_SECS * sample_rate as f64).round() as usize).min(total_frames);
    let hop = ((sample_rate as f64) / 100.0).round().max(1.0) as usize; // ~10 ms
    let num_hops = max_frames / hop;
    if num_hops < 200 {
        return (None, 0.0);
    }

    let mut low_lp = Biquad::butterworth_lowpass(220.0, sample_rate as f64);
    let mut onset = Vec::with_capacity(num_hops);
    let mut low_env = Vec::with_capacity(num_hops);
    let mut prev_full = 0.0f64;
    let mut prev_low = 0.0f64;
    let mut max_onset = 0.0f64;

    for h in 0..num_hops {
        let start = h * hop;
        let end = start + hop;
        let mut full_e = 0.0f64;
        let mut low_e = 0.0f64;
        for f in start..end {
            let m = mono_at(samples, f, channels);
            let l = low_lp.process(m);
            full_e += m * m;
            low_e += l * l;
        }
        let full_rms = (full_e / hop as f64).sqrt();
        let low_rms = (low_e / hop as f64).sqrt();
        let full_flux = (full_rms - prev_full).max(0.0);
        let low_flux = (low_rms - prev_low).max(0.0);
        let val = full_flux + 1.8 * low_flux;
        if val > max_onset {
            max_onset = val;
        }
        onset.push(val);
        low_env.push(low_rms);
        prev_full = full_rms;
        prev_low = low_rms;
    }

    if max_onset < 1e-4 {
        return (None, 0.0);
    }

    // Light 3-tap smoothing prevents non-integer beat periods (e.g. 126 BPM at 10 ms hop)
    // from splitting autocorrelation peaks across adjacent lags and triggering half-BPM picks.
    let smoothed: Vec<f64> = (0..onset.len())
        .map(|i| {
            let prev = if i > 0 { onset[i - 1] } else { onset[i] };
            let next = if i + 1 < onset.len() {
                onset[i + 1]
            } else {
                onset[i]
            };
            0.25 * prev + 0.5 * onset[i] + 0.25 * next
        })
        .collect();

    let mean_onset = smoothed.iter().sum::<f64>() / smoothed.len() as f64;
    if mean_onset <= 1e-7 {
        return (None, 0.0);
    }
    let norm: Vec<f64> = smoothed.iter().map(|v| (v - mean_onset).max(0.0)).collect();
    let hop_secs = hop as f64 / sample_rate as f64;
    let env_rate = 1.0 / hop_secs;

    let min_lag = ((60.0 / MAX_BPM) * env_rate).floor().max(2.0) as usize;
    let max_lag = ((60.0 / MIN_BPM) * env_rate)
        .ceil()
        .min((num_hops / 2) as f64) as usize;
    if max_lag <= min_lag + 2 {
        return (None, 0.0);
    }

    let mut ac = vec![0.0f64; max_lag + 1];
    let mut max_ac = 0.0f64;
    let mut sum_ac = 0.0f64;
    let mut count_ac = 0usize;
    for lag in min_lag..=max_lag {
        let len = norm.len() - lag;
        let mut s = 0.0f64;
        for i in 0..len {
            s += norm[i] * norm[i + lag];
        }
        let v = s / len as f64;
        ac[lag] = v;
        if v > max_ac {
            max_ac = v;
        }
        sum_ac += v;
        count_ac += 1;
    }

    let mean_ac = sum_ac / count_ac.max(1) as f64;
    if max_ac <= 1e-10 || max_ac < mean_ac * 2.5 {
        return (None, 0.0);
    }

    // Choose the shortest period (highest BPM) among strong autocorrelation peaks so
    // half-time multiples don't mask the true beat rate.
    let threshold = max_ac * 0.85;
    let mut chosen_lag = None;
    for lag in min_lag..=max_lag {
        let prev = if lag > min_lag { ac[lag - 1] } else { 0.0 };
        let next = if lag < max_lag { ac[lag + 1] } else { 0.0 };
        if ac[lag] >= threshold && ac[lag] >= prev && ac[lag] >= next {
            chosen_lag = Some(lag);
            break;
        }
    }

    let peak_lag = chosen_lag.unwrap_or_else(|| {
        (min_lag..=max_lag)
            .max_by(|&a, &b| ac[a].total_cmp(&ac[b]))
            .unwrap_or(min_lag)
    });

    // Parabolic interpolation for sub-hop BPM accuracy.
    let refined_lag = if peak_lag > min_lag && peak_lag < max_lag {
        let y0 = ac[peak_lag - 1];
        let y1 = ac[peak_lag];
        let y2 = ac[peak_lag + 1];
        let denom = y0 - 2.0 * y1 + y2;
        if denom.abs() > 1e-12 {
            let delta = (0.5 * (y0 - y2) / denom).clamp(-0.5, 0.5);
            peak_lag as f64 + delta
        } else {
            peak_lag as f64
        }
    } else {
        peak_lag as f64
    };

    let bpm = (60.0 * env_rate) / refined_lag;
    if !(MIN_BPM..=MAX_BPM).contains(&bpm) {
        return (None, 0.0);
    }

    let beat_hops = refined_lag;
    let phase_bins = beat_hops.round().max(1.0) as usize;
    let mut best_phase = 0usize;
    let mut best_phase_score = -1.0f64;
    for p in 0..phase_bins {
        let mut score = 0.0f64;
        let mut k = 0usize;
        loop {
            let idx = (p as f64 + k as f64 * beat_hops).round() as usize;
            if idx >= onset.len() {
                break;
            }
            score += onset[idx];
            k += 1;
        }
        if score > best_phase_score {
            best_phase_score = score;
            best_phase = p;
        }
    }

    // Align downbeat to the strongest of the 4 beat positions in a bar.
    let mut best_bar_beat = 0usize;
    let mut best_bar_score = -1.0f64;
    for bar_offset in 0..4usize {
        let mut score = 0.0f64;
        let mut k = bar_offset;
        loop {
            let idx = (best_phase as f64 + k as f64 * beat_hops).round() as usize;
            if idx >= low_env.len() {
                break;
            }
            score += low_env[idx] + onset[idx] * 0.5;
            k += 4;
        }
        if score > best_bar_score {
            best_bar_score = score;
            best_bar_beat = bar_offset;
        }
    }

    let downbeat_secs = (best_phase as f64 + best_bar_beat as f64 * beat_hops) * hop_secs;
    let duration_secs = total_frames as f64 / sample_rate as f64;
    let clamped_downbeat = downbeat_secs.clamp(0.0, (duration_secs - 0.01).max(0.0));
    (Some(bpm), clamped_downbeat)
}

fn goertzel_power(window: &[f64], target_hz: f64, sample_rate: f64) -> f64 {
    let k = (0.5 + window.len() as f64 * target_hz / sample_rate).floor();
    let omega = 2.0 * PI * k / window.len() as f64;
    let coeff = 2.0 * omega.cos();
    let mut q1 = 0.0f64;
    let mut q2 = 0.0f64;
    for &x in window {
        let q0 = coeff * q1 - q2 + x;
        q2 = q1;
        q1 = q0;
    }
    q1 * q1 + q2 * q2 - coeff * q1 * q2
}

fn detect_camelot_key(samples: &[f32], sample_rate: u32, channels: usize) -> Option<String> {
    let total_frames = samples.len() / channels;
    if total_frames < CHROMA_WINDOW_SIZE {
        return None;
    }

    let usable = total_frames - CHROMA_WINDOW_SIZE;
    let mut chroma = [0.0f64; 12];
    let mut window = vec![0.0f64; CHROMA_WINDOW_SIZE];
    let hann: Vec<f64> = (0..CHROMA_WINDOW_SIZE)
        .map(|i| 0.5 * (1.0 - (2.0 * PI * i as f64 / (CHROMA_WINDOW_SIZE - 1) as f64).cos()))
        .collect();

    let mut active_windows = 0usize;
    let sr = sample_rate as f64;

    for w in 0..CHROMA_NUM_WINDOWS {
        let start = if CHROMA_NUM_WINDOWS == 1 {
            usable / 2
        } else {
            (usable * w) / (CHROMA_NUM_WINDOWS - 1)
        };
        let mut energy = 0.0f64;
        for (i, dst) in window.iter_mut().enumerate() {
            let m = mono_at(samples, start + i, channels);
            energy += m * m;
            *dst = m * hann[i];
        }
        let rms = (energy / CHROMA_WINDOW_SIZE as f64).sqrt();
        if rms < 0.01 {
            continue;
        }
        active_windows += 1;
        // Scan MIDI notes C2 (36) through B5 (83) and fold into 12 pitch classes.
        for midi in 36..=83u32 {
            let freq = 440.0 * 2.0_f64.powf((midi as f64 - 69.0) / 12.0);
            if freq >= sr * 0.45 {
                continue;
            }
            let power = goertzel_power(&window, freq, sr);
            chroma[(midi % 12) as usize] += power;
        }
    }

    if active_windows == 0 {
        return None;
    }

    let max_bin = chroma.iter().copied().fold(0.0f64, f64::max);
    let min_bin = chroma.iter().copied().fold(f64::INFINITY, f64::min);
    let sum_bin: f64 = chroma.iter().sum();
    if sum_bin <= 1e-6 || max_bin <= 0.0 {
        return None;
    }

    // Reject broadband / unpitched signals (e.g., pure click tracks or noise).
    let mean_bin = sum_bin / 12.0;
    let peak_to_mean = max_bin / mean_bin.max(1e-12);
    if (max_bin - min_bin) / max_bin < 0.25 || peak_to_mean < 2.2 {
        return None;
    }

    // Normalize chroma profile before Pearson correlation against Krumhansl-Schmuckler.
    let norm_chroma: Vec<f64> = chroma.iter().map(|&v| v / max_bin).collect();

    let mut best_corr = f64::NEG_INFINITY;
    let mut best_key = None;

    for tonic in 0..12usize {
        let mut rotated = [0.0f64; 12];
        for i in 0..12 {
            rotated[i] = norm_chroma[(tonic + i) % 12];
        }
        let maj_corr = pearson_corr(&rotated, &KS_MAJOR);
        if maj_corr > best_corr {
            best_corr = maj_corr;
            best_key = Some(CAMELOT_MAJOR[tonic]);
        }
        let min_corr = pearson_corr(&rotated, &KS_MINOR);
        if min_corr > best_corr {
            best_corr = min_corr;
            best_key = Some(CAMELOT_MINOR[tonic]);
        }
    }

    if best_corr >= MIN_KEY_CORRELATION {
        best_key.map(str::to_string)
    } else {
        None
    }
}

fn pearson_corr(x: &[f64; 12], y: &[f64; 12]) -> f64 {
    let mean_x = x.iter().sum::<f64>() / 12.0;
    let mean_y = y.iter().sum::<f64>() / 12.0;
    let mut num = 0.0f64;
    let mut den_x = 0.0f64;
    let mut den_y = 0.0f64;
    for i in 0..12 {
        let dx = x[i] - mean_x;
        let dy = y[i] - mean_y;
        num += dx * dy;
        den_x += dx * dx;
        den_y += dy * dy;
    }
    let den = (den_x * den_y).sqrt();
    if den <= 1e-12 {
        0.0
    } else {
        num / den
    }
}

struct BarCandidate {
    start_secs: f64,
    end_secs: f64,
    rms: f64,
    stability: f64,
    vocal_ratio: f64,
}

fn find_best_exit_bar(
    samples: &[f32],
    sample_rate: u32,
    channels: usize,
    bpm: f64,
    downbeat_offset_secs: f64,
) -> (Option<f64>, Option<f64>) {
    let total_frames = samples.len() / channels;
    let duration_secs = total_frames as f64 / sample_rate as f64;
    let bar_secs = 4.0 * 60.0 / bpm;
    let bar_frames = (bar_secs * sample_rate as f64).round() as usize;
    if bar_frames < 4 || duration_secs < bar_secs {
        return (None, None);
    }

    let window_start_secs = (duration_secs - EXIT_WINDOW_SECS).max(0.0);
    let anchor = downbeat_offset_secs.rem_euclid(bar_secs);
    let first_k = ((window_start_secs - anchor) / bar_secs).ceil().max(0.0) as usize;

    let sr = sample_rate as f64;
    let mut candidates = Vec::new();
    let mut max_rms = 0.0f64;

    let mut k = first_k;
    loop {
        let start_secs = anchor + k as f64 * bar_secs;
        let end_secs = start_secs + bar_secs;
        if end_secs > duration_secs {
            break;
        }
        let start_frame = (start_secs * sr).round() as usize;
        let end_frame = (start_frame + bar_frames).min(total_frames);
        let len = end_frame.saturating_sub(start_frame);
        if len < bar_frames / 2 {
            break;
        }

        let mut hp = Biquad::butterworth_highpass(300.0, sr);
        let mut lp = Biquad::butterworth_lowpass(3000.0, sr);
        let mut full_sq = 0.0f64;
        let mut vocal_sq = 0.0f64;
        let mut beat_sq = [0.0f64; 4];
        let mut beat_cnt = [0usize; 4];

        for i in 0..len {
            let m = mono_at(samples, start_frame + i, channels);
            let vocal = lp.process(hp.process(m));
            full_sq += m * m;
            vocal_sq += vocal * vocal;
            let b_idx = ((i * 4) / len).min(3);
            beat_sq[b_idx] += m * m;
            beat_cnt[b_idx] += 1;
        }

        let rms = (full_sq / len as f64).sqrt();
        if rms > max_rms {
            max_rms = rms;
        }
        let vocal_rms = (vocal_sq / len as f64).sqrt();
        let vocal_ratio = vocal_rms / (rms + 1e-9);

        let beat_rms: Vec<f64> = (0..4)
            .map(|i| {
                if beat_cnt[i] == 0 {
                    0.0
                } else {
                    (beat_sq[i] / beat_cnt[i] as f64).sqrt()
                }
            })
            .collect();
        let mean_b = beat_rms.iter().sum::<f64>() / 4.0;
        let var_b = beat_rms
            .iter()
            .map(|&v| (v - mean_b) * (v - mean_b))
            .sum::<f64>()
            / 4.0;
        let stability = if mean_b > 1e-9 {
            (1.0 - (var_b.sqrt() / mean_b)).clamp(0.0, 1.0)
        } else {
            0.0
        };

        candidates.push(BarCandidate {
            start_secs,
            end_secs,
            rms,
            stability,
            vocal_ratio,
        });
        k += 1;
    }

    if max_rms < 1e-3 || candidates.is_empty() {
        return (None, None);
    }

    // Use a conservative floor so quieter rhythmic outro grooves are not discarded
    // when a loud vocal section dominates `max_rms` in the same 32 s window.
    let rms_floor = (max_rms * 0.05).max(0.008);
    let best = candidates
        .into_iter()
        .filter(|c| c.rms >= rms_floor)
        .max_by(|a, b| {
            let score_a = 0.50 * (a.rms / max_rms) + 0.30 * a.stability - 1.50 * a.vocal_ratio;
            let score_b = 0.50 * (b.rms / max_rms) + 0.30 * b.stability - 1.50 * b.vocal_ratio;
            score_a.total_cmp(&score_b)
        });

    match best {
        Some(c) => (Some(c.start_secs), Some(c.end_secs)),
        None => (None, None),
    }
}
