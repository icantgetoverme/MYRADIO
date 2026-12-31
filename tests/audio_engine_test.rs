use std::f64::consts::PI;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use spotify_radio::audio_engine::{
    analyzer, dj_slot, transition, EngineError, TrackBuffer, TransitionStyle, CHANNELS,
    SAMPLE_RATE,
};

fn unique_temp_wav(label: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos();
    std::env::temp_dir().join(format!(
        "spotify_radio_test_{}_{}_{}.wav",
        label,
        std::process::id(),
        nanos
    ))
}

fn write_pcm16_wav(path: &std::path::Path, samples: &[f32], sample_rate: u32, channels: u16) {
    let data_bytes = (samples.len() * 2) as u32;
    let byte_rate = sample_rate * u32::from(channels) * 2;
    let block_align = channels * 2;
    let mut buf = Vec::with_capacity(44 + data_bytes as usize);
    buf.extend_from_slice(b"RIFF");
    buf.extend_from_slice(&(36 + data_bytes).to_le_bytes());
    buf.extend_from_slice(b"WAVE");
    buf.extend_from_slice(b"fmt ");
    buf.extend_from_slice(&16u32.to_le_bytes());
    buf.extend_from_slice(&1u16.to_le_bytes()); // PCM
    buf.extend_from_slice(&channels.to_le_bytes());
    buf.extend_from_slice(&sample_rate.to_le_bytes());
    buf.extend_from_slice(&byte_rate.to_le_bytes());
    buf.extend_from_slice(&block_align.to_le_bytes());
    buf.extend_from_slice(&16u16.to_le_bytes());
    buf.extend_from_slice(b"data");
    buf.extend_from_slice(&data_bytes.to_le_bytes());
    for &s in samples {
        let q = (s.clamp(-1.0, 1.0) * i16::MAX as f32) as i16;
        buf.extend_from_slice(&q.to_le_bytes());
    }
    std::fs::write(path, buf).expect("write wav");
}

fn synth_click_track(bpm: f64, duration_secs: f64, amp: f32) -> Vec<f32> {
    let frames = (duration_secs * SAMPLE_RATE as f64) as usize;
    let beat_secs = 60.0 / bpm;
    let mut out = vec![0.0f32; frames * CHANNELS];
    for frame in 0..frames {
        let t = frame as f64 / SAMPLE_RATE as f64;
        let beat_pos = t % beat_secs;
        let beat_idx = (t / beat_secs).floor() as usize;
        // Short kick/click transient: stronger on beat 0 of every 4-beat bar.
        let kick = if beat_pos < 0.045 {
            let env = (-beat_pos * 85.0).exp();
            let accent = if beat_idx.is_multiple_of(4) { 1.0 } else { 0.72 };
            let freq = 60.0 + 90.0 * (-beat_pos * 50.0).exp();
            (2.0 * PI * freq * beat_pos).sin() * env * accent
        } else {
            0.0
        };
        let s = (kick as f32) * amp;
        out[frame * 2] = s;
        out[frame * 2 + 1] = s;
    }
    out
}

fn synth_tonal_groove(bpm: f64, duration_secs: f64, freqs: &[f64], amp: f32) -> Vec<f32> {
    let frames = (duration_secs * SAMPLE_RATE as f64) as usize;
    let beat_secs = 60.0 / bpm;
    let mut out = vec![0.0f32; frames * CHANNELS];
    for frame in 0..frames {
        let t = frame as f64 / SAMPLE_RATE as f64;
        let beat_pos = t % beat_secs;
        let beat_idx = (t / beat_secs).floor() as usize;
        let kick = if beat_pos < 0.05 {
            let env = (-beat_pos * 70.0).exp();
            let accent = if beat_idx.is_multiple_of(4) { 1.0 } else { 0.75 };
            (2.0 * PI * 70.0 * beat_pos).sin() * env * accent * 0.7
        } else {
            0.0
        };
        let pad = if freqs.is_empty() {
            0.0
        } else {
            freqs
                .iter()
                .map(|f| (2.0 * PI * f * t).sin())
                .sum::<f64>()
                / freqs.len() as f64
                * 0.35
        };
        let s = ((kick + pad) as f32) * amp;
        out[frame * 2] = s;
        out[frame * 2 + 1] = s;
    }
    out
}

fn track_from_pcm(samples: Vec<f32>) -> TrackBuffer {
    let analysis = analyzer::analyze_samples(&samples, SAMPLE_RATE, CHANNELS);
    TrackBuffer {
        sample_rate: SAMPLE_RATE,
        channels: CHANNELS,
        samples,
        analysis,
    }
}

fn rms_mono_range(samples: &[f32], start_frame: usize, end_frame: usize) -> f64 {
    let start = start_frame.min(samples.len() / CHANNELS);
    let end = end_frame.min(samples.len() / CHANNELS);
    if end <= start {
        return 0.0;
    }
    let mut sum = 0.0f64;
    for f in start..end {
        let m = 0.5 * (samples[f * 2] as f64 + samples[f * 2 + 1] as f64);
        sum += m * m;
    }
    (sum / (end - start) as f64).sqrt()
}

fn dft_magnitude(samples: &[f32], start_frame: usize, end_frame: usize, target_hz: f64) -> f64 {
    let start = start_frame.min(samples.len() / CHANNELS);
    let end = end_frame.min(samples.len() / CHANNELS);
    let n = end.saturating_sub(start);
    if n == 0 {
        return 0.0;
    }
    let mut re = 0.0f64;
    let mut im = 0.0f64;
    for (i, f) in (start..end).enumerate() {
        let m = 0.5 * (samples[f * 2] as f64 + samples[f * 2 + 1] as f64);
        let angle = 2.0 * PI * target_hz * (i as f64) / SAMPLE_RATE as f64;
        re += m * angle.cos();
        im -= m * angle.sin();
    }
    (re * re + im * im).sqrt() / n as f64
}

#[test]
fn normal_bpm_match_120_to_126_uses_crossfade_and_rubberband() {
    let a = track_from_pcm(synth_click_track(120.0, 40.0, 0.5));
    let b = track_from_pcm(synth_click_track(126.0, 40.0, 0.5));

    let bpm_a = a.analysis.bpm.expect("bpm A detected");
    let bpm_b = b.analysis.bpm.expect("bpm B detected");
    assert!((bpm_a - 120.0).abs() < 2.0, "expected ~120 BPM, got {bpm_a}");
    assert!((bpm_b - 126.0).abs() < 2.0, "expected ~126 BPM, got {bpm_b}");

    let plan = transition::render_transition(&a, &b, None).expect("render succeeds");
    assert_eq!(plan.style, TransitionStyle::Crossfade);
    let ratio = plan
        .applied_tempo_ratio
        .expect("rubberband tempo ratio should be applied");
    assert!(
        (ratio - 1.05).abs() < 0.03,
        "expected tempo ratio ~1.05 for 120->126, got {ratio}"
    );
    assert!(plan.total_transition_frames > SAMPLE_RATE as usize);
    assert_eq!(
        plan.transition_pcm.len(),
        plan.total_transition_frames * CHANNELS
    );
    assert!(plan.a_body_end_frame <= a.samples.len() / CHANNELS);
    assert!(plan.b_body_start_frame <= b.samples.len() / CHANNELS);
    let peak = plan
        .transition_pcm
        .iter()
        .fold(0.0f32, |acc, &s| acc.max(s.abs()));
    assert!(peak > 0.05 && peak <= 0.99, "unexpected peak {peak}");
}

#[test]
fn half_and_double_time_match_do_not_trigger_echo_out_drop() {
    let t80 = track_from_pcm(synth_click_track(80.0, 40.0, 0.5));
    let t160 = track_from_pcm(synth_click_track(160.0, 40.0, 0.5));
    let plan_half = transition::render_transition(&t80, &t160, None).expect("80->160 render");
    assert_ne!(plan_half.style, TransitionStyle::EchoOutDrop);
    let ratio_half = plan_half
        .applied_tempo_ratio
        .expect("half-time should beatmatch");
    assert!(
        (ratio_half - 1.0).abs() < 0.05,
        "expected half-time ratio ~1.0, got {ratio_half}"
    );

    let t120 = track_from_pcm(synth_click_track(120.0, 40.0, 0.5));
    let t60 = track_from_pcm(synth_click_track(60.0, 40.0, 0.5));
    let plan_double = transition::render_transition(&t120, &t60, None).expect("120->60 render");
    assert_ne!(plan_double.style, TransitionStyle::EchoOutDrop);
    let ratio_double = plan_double
        .applied_tempo_ratio
        .expect("double-time should beatmatch");
    assert!(
        (ratio_double - 1.0).abs() < 0.05,
        "expected double-time ratio ~1.0, got {ratio_double}"
    );
}

#[test]
fn large_bpm_gap_85_to_135_triggers_echo_out_drop() {
    let a = track_from_pcm(synth_tonal_groove(85.0, 40.0, &[110.0, 220.0], 0.5));
    let b = track_from_pcm(synth_tonal_groove(135.0, 40.0, &[146.83, 293.66], 0.5));

    let plan = transition::render_transition(&a, &b, None).expect("echo-out render");
    assert_eq!(plan.style, TransitionStyle::EchoOutDrop);
    assert_eq!(plan.applied_tempo_ratio, None);
    assert!(plan.total_transition_frames > SAMPLE_RATE as usize);
    assert_eq!(
        plan.transition_pcm.len(),
        plan.total_transition_frames * CHANNELS
    );

    // Late tail before hard drop should be attenuated relative to start of tail.
    let drop_start = plan
        .total_transition_frames
        .saturating_sub(plan.b_body_start_frame);
    let early_rms = rms_mono_range(&plan.transition_pcm, 0, SAMPLE_RATE as usize / 2);
    let pre_drop_rms = rms_mono_range(
        &plan.transition_pcm,
        drop_start.saturating_sub(SAMPLE_RATE as usize / 2),
        drop_start,
    );
    assert!(
        pre_drop_rms < early_rms * 0.65,
        "expected HPF/echo-out decay before drop: early={early_rms}, pre_drop={pre_drop_rms}"
    );
    // Low frequency (110 Hz) right before drop should be strongly attenuated by sweeping HPF.
    let early_low = dft_magnitude(&plan.transition_pcm, 0, SAMPLE_RATE as usize / 2, 110.0);
    let late_low = dft_magnitude(
        &plan.transition_pcm,
        drop_start.saturating_sub(SAMPLE_RATE as usize / 2),
        drop_start,
        110.0,
    );
    assert!(
        late_low < early_low * 0.35,
        "expected sweeping HPF to cut 110 Hz: early={early_low}, late={late_low}"
    );
}

#[test]
fn quiet_intro_on_b_triggers_overlay_quiet_intro() {
    // 120 BPM => 1 bar = 2.0 s, 8 bars = 16.0 s.
    let a = track_from_pcm(synth_click_track(120.0, 48.0, 0.5));

    let frames = 48 * SAMPLE_RATE as usize;
    let beat_secs = 0.5;
    let mut b_pcm = vec![0.0f32; frames * CHANNELS];
    for frame in 0..frames {
        let t = frame as f64 / SAMPLE_RATE as f64;
        // First 16 s (8 bars): quiet ambient sine (~-16 dB below main body).
        let s = if t < 16.0 {
            (2.0 * PI * 440.0 * t).sin() * 0.06
        } else {
            let beat_pos = t % beat_secs;
            let kick = if beat_pos < 0.05 {
                (2.0 * PI * 75.0 * beat_pos).sin() * (-beat_pos * 60.0).exp() * 0.5
            } else {
                0.0
            };
            (2.0 * PI * 440.0 * t).sin() * 0.45 + kick
        };
        b_pcm[frame * 2] = s as f32;
        b_pcm[frame * 2 + 1] = s as f32;
    }
    let b = track_from_pcm(b_pcm);
    assert!(
        b.analysis.intro_lufs < b.analysis.global_lufs - 8.0,
        "expected quiet intro < global - 8 dB, got intro={}, global={}",
        b.analysis.intro_lufs,
        b.analysis.global_lufs
    );

    let plan = transition::render_transition(&a, &b, None).expect("overlay render");
    assert_eq!(plan.style, TransitionStyle::OverlayQuietIntro);

    // B's 440 Hz intro must appear right away at full amplitude from frame 0 of transition_pcm.
    let b_intro_start_mag = dft_magnitude(&plan.transition_pcm, 0, SAMPLE_RATE as usize, 440.0);
    let expected_b_mag = dft_magnitude(&b.samples, 0, SAMPLE_RATE as usize, 440.0);
    assert!(
        b_intro_start_mag > expected_b_mag * 0.75,
        "expected B to start immediately at full level: got {b_intro_start_mag}, ref {expected_b_mag}"
    );
    // And A fades out toward the end of the overlay, leaving transition dominated by B's level.
    let tail_start = plan.total_transition_frames.saturating_sub(SAMPLE_RATE as usize / 2);
    let tail_rms = rms_mono_range(&plan.transition_pcm, tail_start, plan.total_transition_frames);
    let b_only_rms = rms_mono_range(&b.samples, tail_start, plan.total_transition_frames);
    assert!(
        (tail_rms - b_only_rms).abs() < 0.03,
        "expected A faded out leaving B alone: tail_rms={tail_rms}, b_only_rms={b_only_rms}"
    );
}

#[test]
fn short_10s_track_uses_short_fallback_without_panic() {
    let short_a = track_from_pcm(synth_click_track(120.0, 10.0, 0.5));
    let normal_b = track_from_pcm(synth_click_track(120.0, 40.0, 0.5));

    assert_eq!(short_a.analysis.best_exit_bar_start, None);
    assert_eq!(short_a.analysis.best_exit_bar_end, None);

    let plan1 = transition::render_transition(&short_a, &normal_b, None).expect("short A fallback");
    assert_eq!(plan1.style, TransitionStyle::ShortFallback);
    assert_eq!(plan1.applied_tempo_ratio, None);
    assert!(plan1.total_transition_frames > 0);
    assert!(plan1.a_body_end_frame <= short_a.samples.len() / CHANNELS);
    assert!(plan1.b_body_start_frame <= normal_b.samples.len() / CHANNELS);

    let plan2 = transition::render_transition(&normal_b, &short_a, None).expect("short B fallback");
    assert_eq!(plan2.style, TransitionStyle::ShortFallback);
}

#[test]
fn soft_limiter_clamps_plus_6db_and_sanitizes_non_finite() {
    let mut loud_a = synth_tonal_groove(120.0, 36.0, &[220.0, 330.0], 1.5);
    let loud_b = synth_tonal_groove(120.0, 36.0, &[220.0, 440.0], 1.5);
    // Inject NaN and Inf inside A's trailing region so they enter transition_pcm.
    let len = loud_a.len();
    loud_a[len - 4000] = f32::NAN;
    loud_a[len - 3998] = f32::INFINITY;
    loud_a[len - 3996] = f32::NEG_INFINITY;

    let mut a = track_from_pcm(loud_a);
    let mut b = track_from_pcm(loud_b);
    a.analysis.bpm = Some(120.0);
    b.analysis.bpm = Some(120.0);
    b.analysis.intro_lufs = b.analysis.global_lufs;

    let plan = transition::render_transition(&a, &b, None).expect("loud render");
    for (i, &s) in plan.transition_pcm.iter().enumerate() {
        assert!(s.is_finite(), "non-finite sample at {i}: {s}");
        assert!(
            s.abs() <= 0.99,
            "sample at {i} exceeded soft limiter ceiling: {s}"
        );
    }

    let mut direct = vec![2.5f32, -2.5, f32::NAN, f32::INFINITY, f32::NEG_INFINITY, 0.25];
    transition::soft_limit(&mut direct);
    assert!(direct.iter().all(|s| s.is_finite() && s.abs() <= 0.99));
    assert!((direct[5] - 0.25).abs() < 1e-6);
}

#[test]
fn dj_slot_mix_with_ducking_attenuates_and_recovers() {
    let total_frames = 3 * SAMPLE_RATE as usize;
    let mut music = vec![0.5f32; total_frames * CHANNELS];
    let mut voice = vec![0.0f32; total_frames * CHANNELS];
    // Voice active between 1.0 s and 1.8 s.
    for frame in SAMPLE_RATE as usize..(18 * SAMPLE_RATE as usize / 10) {
        let t = frame as f64 / SAMPLE_RATE as f64;
        let v = (2.0 * PI * 300.0 * t).sin() as f32 * 0.2;
        voice[frame * 2] = v;
        voice[frame * 2 + 1] = v;
    }

    // Use a silent voice carrier to verify exact music gain attenuation during speech
    // by testing with a tiny non-zero DC-free voice signal vs measuring music baseline.
    dj_slot::mix_with_ducking(&mut music, &voice, SAMPLE_RATE, CHANNELS);

    // Before voice: untouched ~0.5
    let before = music[1000 * CHANNELS];
    assert!((before - 0.5).abs() < 0.01, "expected ~0.5 before voice, got {before}");

    // During voice (1.4 s): subtract known voice value to inspect ducked music level (~-10 dB => ~0.158)
    let mid_frame = 14 * SAMPLE_RATE as usize / 10;
    let ducked_music = music[mid_frame * CHANNELS] - voice[mid_frame * CHANNELS];
    assert!(
        ducked_music < 0.20 && ducked_music > 0.12,
        "expected ~-10 dB ducking (~0.158), got {ducked_music}"
    );

    // Well after voice (2.9 s): recovered smoothly back near 0.5
    let after = music[(29 * SAMPLE_RATE as usize / 10) * CHANNELS];
    assert!(after > 0.45, "expected recovery near 0.5, got {after}");
}

#[test]
fn best_exit_bar_prefers_rhythmic_instrumental_over_vocal_and_silence() {
    // 48 s track at 120 BPM (bar = 2.0 s):
    // [0..24s]: steady rhythmic groove (70 Hz kick + 6 kHz hat)
    // [24..32s]: clean instrumental exit window (70 Hz kick + 6 kHz hat) -> should win!
    // [32..40s]: heavy vocal-band 1 kHz sine over kick -> penalized!
    // [40..48s]: silence -> rejected!
    let frames = 48 * SAMPLE_RATE as usize;
    let beat_secs = 0.5;
    let mut pcm = vec![0.0f32; frames * CHANNELS];
    for frame in 0..frames {
        let t = frame as f64 / SAMPLE_RATE as f64;
        let beat_pos = t % beat_secs;
        let kick = if beat_pos < 0.06 {
            (2.0 * PI * 70.0 * beat_pos).sin() * (-beat_pos * 55.0).exp() * 0.65
        } else {
            0.0
        };
        let hat = if (beat_pos - 0.25).abs() < 0.03 {
            (2.0 * PI * 6000.0 * t).sin() * 0.18
        } else {
            0.0
        };
        let s = if t < 32.0 {
            kick + hat
        } else if t < 40.0 {
            kick + (2.0 * PI * 1000.0 * t).sin() * 0.55
        } else {
            0.0
        };
        pcm[frame * 2] = s as f32;
        pcm[frame * 2 + 1] = s as f32;
    }

    let analysis = analyzer::analyze_samples(&pcm, SAMPLE_RATE, CHANNELS);
    let start = analysis
        .best_exit_bar_start
        .expect("expected best_exit_bar_start");
    let end = analysis
        .best_exit_bar_end
        .expect("expected best_exit_bar_end");
    assert!(end > start && (end - start - 2.0).abs() < 0.15);
    assert!(
        start >= 16.0 && end <= 32.2,
        "expected instrumental exit bar in [16, 32], got [{start}, {end}]"
    );
}

#[test]
fn bass_swap_attenuates_a_low_band_while_preserving_high_band() {
    // Track A: constant 60 Hz bass + 3 kHz high tone + soft 120 BPM clicks.
    let frames = 40 * SAMPLE_RATE as usize;
    let mut pcm_a = vec![0.0f32; frames * CHANNELS];
    for frame in 0..frames {
        let t = frame as f64 / SAMPLE_RATE as f64;
        let s = (2.0 * PI * 60.0 * t).sin() * 0.4 + (2.0 * PI * 3000.0 * t).sin() * 0.3;
        pcm_a[frame * 2] = s as f32;
        pcm_a[frame * 2 + 1] = s as f32;
    }
    // Track B: silent except a low kick right at beat boundaries so bass swap cuts A's 60 Hz.
    let mut pcm_b = vec![0.0f32; frames * CHANNELS];
    for frame in 0..frames {
        let t = frame as f64 / SAMPLE_RATE as f64;
        let beat_pos = t % 0.5;
        let kick = if beat_pos < 0.04 {
            (2.0 * PI * 90.0 * beat_pos).sin() * (-beat_pos * 80.0).exp() * 0.5
        } else {
            0.0
        };
        pcm_b[frame * 2] = kick as f32;
        pcm_b[frame * 2 + 1] = kick as f32;
    }

    let mut a = track_from_pcm(pcm_a);
    let mut b = track_from_pcm(pcm_b);
    a.analysis.bpm = Some(120.0);
    a.analysis.downbeat_offset_secs = 0.0;
    a.analysis.best_exit_bar_start = Some(32.0);
    a.analysis.best_exit_bar_end = Some(34.0);
    b.analysis.bpm = Some(120.0);
    b.analysis.downbeat_offset_secs = 0.0;
    b.analysis.intro_lufs = b.analysis.global_lufs;

    let plan = transition::render_transition(&a, &b, None).expect("bass swap render");
    assert_eq!(plan.style, TransitionStyle::Crossfade);

    // Measure A's 60 Hz vs 3 kHz energy between 55% and 80% of the overlap (well after kick swap,
    // before equal-power fade fully mutes A).
    let s = plan.total_transition_frames * 55 / 100;
    let e = plan.total_transition_frames * 80 / 100;
    let low_mag = dft_magnitude(&plan.transition_pcm, s, e, 60.0);
    let high_mag = dft_magnitude(&plan.transition_pcm, s, e, 3000.0);
    assert!(
        high_mag > 0.04,
        "expected A's 3 kHz high band preserved, got {high_mag}"
    );
    assert!(
        low_mag < high_mag * 0.25,
        "expected A's 60 Hz bass strongly cut by bass swap: low={low_mag}, high={high_mag}"
    );
}

#[test]
fn analyze_pcm_decodes_real_wav_file_and_detects_bpm_and_camelot_key() {
    // A minor triad (A3=220, C4=261.63, E4=329.63) with 120 BPM kicks -> 8A.
    let pcm = synth_tonal_groove(120.0, 36.0, &[220.0, 261.63, 329.63], 0.55);
    let path = unique_temp_wav("aminor_120");
    write_pcm16_wav(&path, &pcm, SAMPLE_RATE, CHANNELS as u16);

    let result = analyzer::analyze_pcm(&path);
    let decoded = analyzer::decode_to_track_buffer(&path);
    let _ = std::fs::remove_file(&path);

    let analysis = result.expect("analyze_pcm succeeds");
    let bpm = analysis.bpm.expect("BPM should be detected");
    assert!((bpm - 120.0).abs() < 2.0, "expected ~120 BPM, got {bpm}");
    assert_eq!(
        analysis.key_camelot.as_deref(),
        Some("8A"),
        "expected A minor = 8A, got {:?}",
        analysis.key_camelot
    );
    assert!((analysis.duration_secs - 36.0).abs() < 0.1);
    assert!(analysis.intro_lufs.is_finite());
    assert!(analysis.global_lufs.is_finite());

    let buf = decoded.expect("decode_to_track_buffer succeeds");
    assert_eq!(buf.sample_rate, SAMPLE_RATE);
    assert_eq!(buf.channels, CHANNELS);
    assert!(!buf.samples.is_empty());
}

#[test]
fn analyzer_returns_none_key_for_silence_and_unpitched_clicks() {
    let silence = vec![0.0f32; 10 * SAMPLE_RATE as usize * CHANNELS];
    let s_analysis = analyzer::analyze_samples(&silence, SAMPLE_RATE, CHANNELS);
    assert_eq!(s_analysis.bpm, None);
    assert_eq!(s_analysis.key_camelot, None);
    assert!(s_analysis.intro_lufs.is_finite());
    assert!(s_analysis.global_lufs.is_finite());

    let clicks = synth_click_track(120.0, 20.0, 0.5);
    let c_analysis = analyzer::analyze_samples(&clicks, SAMPLE_RATE, CHANNELS);
    assert!(c_analysis.bpm.is_some());
    assert_eq!(
        c_analysis.key_camelot, None,
        "unpitched click track should not claim a Camelot key, got {:?}",
        c_analysis.key_camelot
    );
}

#[test]
fn render_transition_rejects_empty_or_invalid_buffer() {
    let valid = track_from_pcm(synth_click_track(120.0, 36.0, 0.4));
    let mut empty = valid.clone();
    empty.samples.clear();
    assert!(matches!(
        transition::render_transition(&empty, &valid, None),
        Err(EngineError::InvalidBuffer(_))
    ));

    let mut bad_rate = valid.clone();
    bad_rate.sample_rate = 0;
    assert!(matches!(
        transition::render_transition(&valid, &bad_rate, None),
        Err(EngineError::InvalidBuffer(_))
    ));
}

#[test]
fn render_transition_integrates_dj_clip_ducking_and_soft_limit() {
    let frames = 36 * SAMPLE_RATE as usize;
    let make_track = |amp: f32| {
        let pcm = vec![amp; frames * CHANNELS];
        let mut t = track_from_pcm(pcm);
        t.analysis.bpm = Some(120.0);
        t.analysis.downbeat_offset_secs = 0.0;
        t.analysis.best_exit_bar_start = Some(28.0);
        t.analysis.best_exit_bar_end = Some(30.0);
        t.analysis.intro_lufs = t.analysis.global_lufs;
        t
    };

    let a = make_track(0.5);
    let b = make_track(0.5);
    let no_dj = transition::render_transition(&a, &b, None).expect("render without dj");

    // 1.5 s voice clip active from the beginning of the transition.
    let dj_frames = 3 * SAMPLE_RATE as usize / 2;
    let mut dj_clip = vec![0.0f32; dj_frames * CHANNELS];
    for frame in 0..dj_frames {
        let t = frame as f64 / SAMPLE_RATE as f64;
        let s = (2.0 * PI * 320.0 * t).sin() as f32 * 0.25;
        dj_clip[frame * 2] = s;
        dj_clip[frame * 2 + 1] = s;
    }

    let with_dj = transition::render_transition(&a, &b, Some(&dj_clip)).expect("render with dj");
    assert_eq!(with_dj.total_transition_frames, no_dj.total_transition_frames);
    assert!(with_dj
        .transition_pcm
        .iter()
        .all(|s| s.is_finite() && s.abs() <= 0.99));

    // Sample during active DJ window where music was modified by ducking + voice.
    let check_start = SAMPLE_RATE as usize / 2;
    let check_end = SAMPLE_RATE as usize;
    let diff: f32 = (check_start..check_end)
        .map(|f| (with_dj.transition_pcm[f * 2] - no_dj.transition_pcm[f * 2]).abs())
        .sum::<f32>()
        / (check_end - check_start) as f32;
    assert!(diff > 0.05, "expected DJ clip ducking/mix to change output, diff={diff}");
}

#[test]
fn dj_clip_with_hot_music_soft_limits_instead_of_hard_clipping() {
    let frames = 36 * SAMPLE_RATE as usize;
    let make_hot = |amp: f32| {
        let mut t = track_from_pcm(vec![amp; frames * CHANNELS]);
        t.analysis.bpm = Some(120.0);
        t.analysis.downbeat_offset_secs = 0.0;
        t.analysis.best_exit_bar_start = Some(28.0);
        t.analysis.best_exit_bar_end = Some(30.0);
        t.analysis.intro_lufs = t.analysis.global_lufs;
        t
    };

    // Short 0.25 s voice clip at start so gain recovers to 1.0 well before midpoint.
    let dj_frames = SAMPLE_RATE as usize / 4;
    let mut dj_clip = vec![0.0f32; dj_frames * CHANNELS];
    for f in 0..dj_frames {
        let s = (2.0 * PI * 320.0 * f as f64 / SAMPLE_RATE as f64).sin() as f32 * 0.2;
        dj_clip[f * 2] = s;
        dj_clip[f * 2 + 1] = s;
    }

    // Equal-power midpoint sums both tracks by sqrt(2) ~= 1.414, so amp=0.80 -> ~1.13
    // and amp=1.20 -> ~1.70. Pre-clamping to 0.99 would flatten both to identical output.
    let mid_a = make_hot(0.80);
    let mid_b = make_hot(0.80);
    let hot_a = make_hot(1.20);
    let hot_b = make_hot(1.20);

    let plan_mid = transition::render_transition(&mid_a, &mid_b, Some(&dj_clip)).expect("mid");
    let plan_hot = transition::render_transition(&hot_a, &hot_b, Some(&dj_clip)).expect("hot");

    assert!(plan_mid
        .transition_pcm
        .iter()
        .all(|s| s.is_finite() && s.abs() <= 0.99));
    assert!(plan_hot
        .transition_pcm
        .iter()
        .all(|s| s.is_finite() && s.abs() <= 0.99));

    let sample_frame = plan_mid.total_transition_frames / 2;
    let v_mid = plan_mid.transition_pcm[sample_frame * CHANNELS];
    let v_hot = plan_hot.transition_pcm[sample_frame * CHANNELS];
    assert!(
        v_hot > v_mid + 0.01 && v_hot <= 0.99,
        "expected smooth soft-limiter knee preserving peak ordering (not hard-clip flat-top): mid={v_mid}, hot={v_hot}"
    );
}

#[test]
fn bass_swap_skipped_when_b_has_no_kick() {
    let frames = 40 * SAMPLE_RATE as usize;
    let mut pcm_a = vec![0.0f32; frames * CHANNELS];
    let mut pcm_b = vec![0.0f32; frames * CHANNELS];
    for frame in 0..frames {
        let t = frame as f64 / SAMPLE_RATE as f64;
        let sa = (2.0 * PI * 60.0 * t).sin() * 0.4 + (2.0 * PI * 3000.0 * t).sin() * 0.3;
        pcm_a[frame * 2] = sa as f32;
        pcm_a[frame * 2 + 1] = sa as f32;
        // Kickless high-frequency ambient pad on B (low-band energy far below 0.02).
        let sb = (2.0 * PI * 2000.0 * t).sin() * 0.05;
        pcm_b[frame * 2] = sb as f32;
        pcm_b[frame * 2 + 1] = sb as f32;
    }

    let mut a = track_from_pcm(pcm_a);
    let mut b = track_from_pcm(pcm_b);
    a.analysis.bpm = Some(120.0);
    a.analysis.downbeat_offset_secs = 0.0;
    a.analysis.best_exit_bar_start = Some(32.0);
    a.analysis.best_exit_bar_end = Some(34.0);
    b.analysis.bpm = Some(120.0);
    b.analysis.downbeat_offset_secs = 0.0;
    b.analysis.intro_lufs = b.analysis.global_lufs;

    let plan = transition::render_transition(&a, &b, None).expect("kickless render");
    assert_eq!(plan.style, TransitionStyle::Crossfade);

    let s = plan.total_transition_frames * 55 / 100;
    let e = plan.total_transition_frames * 80 / 100;
    let low_mag = dft_magnitude(&plan.transition_pcm, s, e, 60.0);
    let high_mag = dft_magnitude(&plan.transition_pcm, s, e, 3000.0);
    assert!(
        low_mag > high_mag * 0.90,
        "expected A's 60 Hz bass preserved when B has no kick: low={low_mag}, high={high_mag}"
    );
}

#[test]
fn silent_trailing_track_avoids_dead_silence_and_all_silent_uses_short_fallback() {
    let frames = 40 * SAMPLE_RATE as usize;
    let mut tail_silent = vec![0.0f32; frames * CHANNELS];
    // Real audio only in [0..10s]; [10..40s] is dead silence.
    let active_end = 10 * SAMPLE_RATE as usize;
    let active = synth_click_track(120.0, 10.0, 0.5);
    tail_silent[..active.len()].copy_from_slice(&active);

    let mut a = track_from_pcm(tail_silent);
    a.analysis.bpm = Some(120.0);
    a.analysis.downbeat_offset_secs = 0.0;
    a.analysis.best_exit_bar_start = None;
    a.analysis.best_exit_bar_end = None;

    let mut b = track_from_pcm(synth_click_track(120.0, 40.0, 0.5));
    b.analysis.bpm = Some(120.0);
    b.analysis.intro_lufs = b.analysis.global_lufs;

    let xfade = transition::render_transition(&a, &b, None).expect("trailing-silent xfade");
    assert_eq!(xfade.style, TransitionStyle::Crossfade);
    assert!(
        xfade.a_body_end_frame < active_end,
        "expected exit bar before trailing silence ({active_end}), got {}",
        xfade.a_body_end_frame
    );

    // Also verify EchoOutDrop skips trailing silence when BPM gaps trigger echo-out.
    let mut b_gap = b.clone();
    b_gap.analysis.bpm = Some(135.0);
    let echo = transition::render_transition(&a, &b_gap, None).expect("trailing-silent echo");
    assert_eq!(echo.style, TransitionStyle::EchoOutDrop);
    assert!(
        echo.a_body_end_frame < active_end,
        "expected echo tail before trailing silence ({active_end}), got {}",
        echo.a_body_end_frame
    );

    // Entirely silent >= 32 s track A must fall back cleanly to ShortFallback without panic.
    let mut all_silent = track_from_pcm(vec![0.0f32; frames * CHANNELS]);
    all_silent.analysis.bpm = Some(120.0);
    let fallback = transition::render_transition(&all_silent, &b, None).expect("all-silent");
    assert_eq!(fallback.style, TransitionStyle::ShortFallback);
    assert_eq!(fallback.applied_tempo_ratio, None);
    let fallback_echo =
        transition::render_transition(&all_silent, &b_gap, None).expect("all-silent echo");
    assert_eq!(fallback_echo.style, TransitionStyle::ShortFallback);
}

#[test]
fn missing_and_zero_bpm_trigger_echo_out_drop() {
    let base_a = track_from_pcm(synth_tonal_groove(120.0, 40.0, &[110.0, 220.0], 0.5));
    let base_b = track_from_pcm(synth_tonal_groove(120.0, 40.0, &[146.83, 293.66], 0.5));

    for bad_bpm in [None, Some(0.0)] {
        let mut a = base_a.clone();
        a.analysis.bpm = bad_bpm;
        let plan_a = transition::render_transition(&a, &base_b, None).expect("bad bpm A");
        assert_eq!(plan_a.style, TransitionStyle::EchoOutDrop);
        assert_eq!(plan_a.applied_tempo_ratio, None);

        let mut b = base_b.clone();
        b.analysis.bpm = bad_bpm;
        let plan_b = transition::render_transition(&base_a, &b, None).expect("bad bpm B");
        assert_eq!(plan_b.style, TransitionStyle::EchoOutDrop);
        assert_eq!(plan_b.applied_tempo_ratio, None);
    }
}

#[test]
fn just_over_10_percent_bpm_gap_triggers_echo_out_drop() {
    let mut a = track_from_pcm(synth_tonal_groove(120.0, 40.0, &[110.0, 220.0], 0.5));
    let mut b = track_from_pcm(synth_tonal_groove(135.0, 40.0, &[146.83, 293.66], 0.5));
    a.analysis.bpm = Some(120.0);
    b.analysis.bpm = Some(135.0); // 12.5% > 10%

    let plan = transition::render_transition(&a, &b, None).expect("120->135 render");
    assert_eq!(plan.style, TransitionStyle::EchoOutDrop);
    assert_eq!(plan.applied_tempo_ratio, None);
}

#[test]
fn ffmpeg_streaming_fallback_decodes_aiff_file() {
    let aiff_path = unique_temp_wav("fallback").with_extension("aiff");
    let status = std::process::Command::new("ffmpeg")
        .args([
            "-v",
            "error",
            "-y",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:duration=1",
            "-ar",
            "44100",
            "-ac",
            "2",
        ])
        .arg(&aiff_path)
        .status()
        .expect("run ffmpeg to generate test AIFF");
    assert!(status.success(), "ffmpeg failed generating AIFF fixture");

    let decoded = analyzer::decode_to_track_buffer(&aiff_path);
    let _ = std::fs::remove_file(&aiff_path);

    let buf = decoded.expect("streaming ffmpeg fallback should decode AIFF");
    assert_eq!(buf.sample_rate, SAMPLE_RATE);
    assert_eq!(buf.channels, CHANNELS);
    assert!(buf.samples.len() >= SAMPLE_RATE as usize * CHANNELS / 2);
    assert!((buf.analysis.duration_secs - 1.0).abs() < 0.1);
}

#[test]
fn analyze_pcm_errors_on_missing_or_corrupt_file() {
    let missing = unique_temp_wav("does_not_exist");
    assert!(analyzer::analyze_pcm(&missing).is_err());

    let corrupt = unique_temp_wav("corrupt");
    std::fs::write(&corrupt, b"not a valid audio file at all").expect("write corrupt");
    let res = analyzer::analyze_pcm(&corrupt);
    let _ = std::fs::remove_file(&corrupt);
    assert!(res.is_err());
}
