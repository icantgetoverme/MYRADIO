use super::sanitize_sample;

const DUCK_GAIN_LINEAR: f32 = 0.316_227_76; // ~ -10 dB
const ACTIVITY_THRESHOLD: f32 = 1e-3;
const ATTACK_SECS: f64 = 0.020;
const RELEASE_SECS: f64 = 0.250;
const HOLD_SECS: f64 = 0.120;
const MAX_SAFE_PEAK: f32 = 0.99;

/// Mixes `dj_clip` over interleaved `music` while smoothly attenuating `music`
/// by ~10 dB during active voice segments, clamping output safely to avoid clipping.
pub fn mix_with_ducking(music: &mut [f32], dj_clip: &[f32], sample_rate: u32, channels: usize) {
    mix_with_ducking_unclamped(music, dj_clip, sample_rate, channels);
    for sample in music {
        *sample = sanitize_sample(*sample).clamp(-MAX_SAFE_PEAK, MAX_SAFE_PEAK);
    }
}

/// Mixes `dj_clip` over interleaved `music` with smooth ~10 dB ducking without clamping,
/// letting the master soft limiter shape peaks smoothly above the threshold.
pub(crate) fn mix_with_ducking_unclamped(
    music: &mut [f32],
    dj_clip: &[f32],
    sample_rate: u32,
    channels: usize,
) {
    if music.is_empty() || dj_clip.is_empty() || sample_rate == 0 || channels == 0 {
        return;
    }

    let music_frames = music.len() / channels;
    let voice_frames = dj_clip.len() / channels;
    if music_frames == 0 {
        return;
    }

    let attack_coeff = (-1.0 / (ATTACK_SECS * sample_rate as f64)).exp() as f32;
    let release_coeff = (-1.0 / (RELEASE_SECS * sample_rate as f64)).exp() as f32;
    let hold_frames = (HOLD_SECS * sample_rate as f64).round() as usize;

    let mut gain = 1.0f32;
    let mut hold_remaining = 0usize;

    for frame in 0..music_frames {
        let base = frame * channels;
        let voice_peak = if frame < voice_frames {
            let mut peak = 0.0f32;
            for ch in 0..channels {
                peak = peak.max(sanitize_sample(dj_clip[base + ch]).abs());
            }
            peak
        } else {
            0.0
        };

        if voice_peak >= ACTIVITY_THRESHOLD {
            hold_remaining = hold_frames;
        } else {
            hold_remaining = hold_remaining.saturating_sub(1);
        }

        let target = if hold_remaining > 0 {
            DUCK_GAIN_LINEAR
        } else {
            1.0
        };
        let coeff = if target < gain {
            attack_coeff
        } else {
            release_coeff
        };
        gain = target + coeff * (gain - target);

        for ch in 0..channels {
            let m = sanitize_sample(music[base + ch]) * gain;
            let v = if frame < voice_frames {
                sanitize_sample(dj_clip[base + ch])
            } else {
                0.0
            };
            music[base + ch] = m + v;
        }
    }
}
