//! Screen and audio capture on the `Media` driver, run by `sinex-session`.
//! Screen capture takes a still of each output at an interval (`grim`, JPEG);
//! audio capture records fixed-length segments of the default source
//! (`pw-record`, 16 kHz mono, encoded to Opus with `ffmpeg` when it is
//! present). Each segment is one stored material and one `media.segment` event;
//! reading text from screens and speech from audio are derivations over those
//! events (the `screen-text` derivation in `sinexd`).
use serde_json::{Value, json};
use sinex_model::event_types::session::MediaSegment;
use sinex_model::json::JsonExt;
use sinex_model::{Class, InputRef, Timestamp};
#[cfg(test)]
use sinex_source_core::DeclaredSource;
use sinex_source_core::RecordResult;
use sinex_source_core::discovery::{
    CaptureOption, CaptureStream, CaptureValue, CapturedBy, DiscoverySpec,
};
use sinex_source_core::drivers::media::{self, Media};
use sinex_source_core::registry::{Expectation, Origin, Shape, SourceSpec};
use sinex_source_core::{RecordContext, RecordError};
use sinex_source_core::{Stateless, StatelessParser};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

pub const SPEC: SourceSpec = SourceSpec {
    name: "session.media",
    origin: Origin::Input(Shape::Media),
    expect: Expectation::continuous_days(2),
    purpose: "recall: what was on screen and said; screen text and transcripts",
    // Whatever was on screen or within the microphone's reach.
    class: Class::Guarded,
    parser: "media-segment",
    parser_version: 2,
    event_types: &["media.segment"],
    framer: sinex_source_core::Framer::export(
        media::whole,
        sinex_source_core::drivers::export_archive::Framing::Whole,
    ),
    ..SourceSpec::DEFAULT
};

pub struct MediaParser;

fn ts(v: &Value) -> Option<Timestamp> {
    let ns: i128 = match v {
        Value::String(s) => s.parse().ok()?,
        Value::Number(n) => n.as_i64()?.into(),
        _ => return None,
    };
    Timestamp::from_unix_ns(ns).ok()
}

impl StatelessParser for MediaParser {
    type Record<'a> = &'a [u8];
    type Payload = MediaSegment;

    fn parse(
        &self,
        record: &&[u8],

        context: &RecordContext<'_>,
    ) -> Result<Vec<MediaSegment>, RecordError> {
        let m = &context.manifest.details;
        let started_at =
            ts(m.get("started_ns").unwrap_or(&Value::Null)).record("segment has no start")?;
        let ended_at = ts(m.get("ended_ns").unwrap_or(&Value::Null)).unwrap_or(started_at);
        let s = |k: &str| m.str(k).map(str::to_owned);
        let n = |k: &str| m.u64(k).and_then(|v| u32::try_from(v).ok());
        Ok(vec![MediaSegment {
            kind: s("kind").record("segment has no kind")?,
            started_at,
            ended_at,
            mime: s("mime").unwrap_or_else(|| "application/octet-stream".into()),
            bytes: record.len() as u64,
            target: s("target"),
            width: n("width"),
            height: n("height"),
            accessibility_text: match m.get("accessibility_text") {
                None | Some(Value::Null) => None,
                Some(Value::String(text)) => Some(text.clone()),
                Some(_) => return Err(RecordError::new("accessibility_text is not text")),
            },
        }])
    }
}

pub fn driver(spool: PathBuf, host: String, kind: &str) -> Media {
    Media {
        spool,
        input: InputRef {
            kind: "media".into(),
            locator: format!("sinex-session:{kind}"),
            host,
        },
    }
}

fn stem(start: Timestamp, end: Timestamp, kind: &str) -> String {
    format!("{:020}-{:020}.{kind}", start.unix_ns(), end.unix_ns())
}

/// Outputs (monitors) and their pixel sizes, from Hyprland.
pub fn outputs() -> Vec<(String, u32, u32)> {
    outputs_until(&sinex_source_core::capture::CaptureStop::new(None))
}

fn outputs_until(stop: &sinex_source_core::capture::CaptureStop) -> Vec<(String, u32, u32)> {
    let Ok(Some(out)) = stop.output(Command::new("hyprctl").args(["monitors", "-j"])) else {
        return Vec::new();
    };
    serde_json::from_slice::<Vec<Value>>(&out)
        .unwrap_or_default()
        .into_iter()
        .filter_map(|m| {
            let name = m["name"].as_str()?.to_owned();
            let w = m["width"].as_u64().and_then(|v| u32::try_from(v).ok());
            let h = m["height"].as_u64().and_then(|v| u32::try_from(v).ok());
            Some((name, w.unwrap_or(0), h.unwrap_or(0)))
        })
        .collect()
}

/// Take a still of every output each `every`, until capture stops. Returns the stills written.
fn capture_screen(
    spool: &Path,
    every: Duration,
    stop: &sinex_source_core::capture::CaptureStop,
) -> std::io::Result<u64> {
    std::fs::create_dir_all(spool)?;
    let mut n = 0;
    while !stop.stopped() {
        let tick = Instant::now();
        // Without Hyprland to name the outputs, one still of everything.
        let mut targets: Vec<(Option<String>, u32, u32)> = outputs_until(stop)
            .into_iter()
            .map(|(n, w, h)| (Some(n), w, h))
            .collect();
        if targets.is_empty() {
            targets.push((None, 0, 0));
        }
        for (output, width, height) in targets {
            let at = Timestamp::now();
            let kind = format!("screen-{}", output.as_deref().unwrap_or("all"));
            let st = stem(at, at, &kind);
            let partial = spool.join(format!("{st}.jpg.partial"));
            let mut grim = Command::new("grim");
            if let Some(o) = &output {
                grim.args(["-o", o]);
            }
            grim.args(["-t", "jpeg", "-q", "75"])
                .arg(&partial)
                .stderr(Stdio::null());
            let ok = stop
                .status(&mut grim)
                .is_ok_and(|s| s.is_some_and(|s| s.success()));
            if !ok {
                let _ = std::fs::remove_file(&partial);
                continue;
            }
            media::publish_segment(
                spool,
                &partial,
                &st,
                "jpg",
                &json!({
                    "kind": "screen", "started_ns": at.unix_ns().to_string(), "ended_ns": at.unix_ns().to_string(),
                    "mime": "image/jpeg", "target": output.as_deref().unwrap_or("all"),
                    "width": (width > 0).then_some(width), "height": (height > 0).then_some(height),
                    "media_type": "image/jpeg",
                }),
            )?;
            n += 1;
        }
        stop.wait(every.saturating_sub(tick.elapsed()));
    }
    Ok(n)
}

/// Record the default audio source in segments of `segment`, until capture
/// stops. Returns the segments written.
fn capture_audio(
    spool: &Path,
    segment: Duration,
    stop: &sinex_source_core::capture::CaptureStop,
) -> std::io::Result<u64> {
    std::fs::create_dir_all(spool)?;
    let encode = stop
        .status(
            Command::new("ffmpeg")
                .arg("-version")
                .stdout(Stdio::null())
                .stderr(Stdio::null()),
        )
        .is_ok_and(|status| status.is_some_and(|s| s.success()));
    let mut n = 0;
    while !stop.stopped() {
        let start = Timestamp::now();
        let wav = spool.join(format!(".{}.wav.partial", start.unix_ns()));
        let mut command = Command::new("pw-record");
        command
            .args(["--rate", "16000", "--channels", "1", "--format", "s16"])
            .arg(&wav)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let Some(mut child) = stop.spawn(&mut command)? else {
            break;
        };
        stop.wait(segment);
        child.interrupt();
        child.wait()?;
        let end = Timestamp::now();
        if !wav.exists() {
            continue;
        }
        let st = stem(start, end, "audio");
        let (file, ext, mime) = if encode {
            let ogg = spool.join(format!(".{}.ogg.partial", start.unix_ns()));
            let mut command = Command::new("ffmpeg");
            command
                .args(["-loglevel", "error", "-y", "-i"])
                .arg(&wav)
                .args(["-c:a", "libopus", "-b:a", "24k", "-f", "ogg"])
                .arg(&ogg);
            let ok = stop
                .status(&mut command)
                .is_ok_and(|s| s.is_some_and(|s| s.success()));
            if ok {
                std::fs::remove_file(&wav)?;
                (ogg, "ogg", "audio/ogg")
            } else {
                (wav, "wav", "audio/wav")
            }
        } else {
            (wav, "wav", "audio/wav")
        };
        media::publish_segment(
            spool,
            &file,
            &st,
            ext,
            &json!({
                "kind": "audio", "started_ns": start.unix_ns().to_string(), "ended_ns": end.unix_ns().to_string(),
                "mime": mime, "target": "default", "media_type": mime,
            }),
        )?;
        n += 1;
    }
    Ok(n)
}

/// What a media binding captures: the `kind` option, `screen` or `audio`.
fn media(b: &sinex_source_core::binding::Binding) -> Result<&'static str, String> {
    match b.settings.option("kind") {
        Some("screen") => Ok("screen"),
        Some("audio") => Ok("audio"),
        other => Err(format!("media: kind {other:?}; one of screen, audio")),
    }
}

/// The capture interval option `key` in seconds, `default` when unset. Zero
/// would capture without pausing, so it is refused like any other value that
/// is not a positive whole number.
fn interval(
    b: &sinex_source_core::binding::Binding,
    key: &str,
    default: u64,
) -> Result<Duration, String> {
    match b.settings.options.get(key) {
        None => Ok(Duration::from_secs(default)),
        // A command's key=value pair gives the number as text.
        Some(value) => match value {
            Value::String(text) => text.parse().ok(),
            value => value.as_u64(),
        }
        .filter(|seconds| *seconds > 0)
        .map(Duration::from_secs)
        .ok_or_else(|| format!("media: {key} {value}; a positive number of seconds")),
    }
}

/// The binding's capture interval: `every` for screens, `segment` for audio.
fn capture_interval(b: &sinex_source_core::binding::Binding) -> Result<Duration, String> {
    match media(b)? {
        "screen" => interval(b, "every", 60),
        _ => interval(b, "segment", 300),
    }
}

super::input_format! {
    /// `stage --parser media SPOOL`: screen stills (option `kind: screen`, every
    /// `every` seconds, 60 by default) or audio segments (`kind: audio`,
    /// `segment` seconds each, 300 by default), captured into SPOOL.
    pub FORMAT = "media" {
    specs: [SPEC],
    parser: |_b| Stateless(MediaParser),
    discovery: DiscoverySpec {
        captured_by: CapturedBy::Session,
        streams: &[
            CaptureStream {
                spool: "screen",
                options: &[CaptureOption { name: "kind", value: CaptureValue::Text("screen") }],
                capabilities: &["wayland", "grim"],
            },
            CaptureStream {
                spool: "audio",
                options: &[CaptureOption { name: "kind", value: CaptureValue::Text("audio") }],
                capabilities: &["pipewire", "pw-record"],
            },
        ],
        ..DiscoverySpec::DEFAULT
    },
    plan: |spool, settings| {
        let b = sinex_source_core::binding::Binding::of(&SPEC, spool, settings.clone());
        let kind = media(&b)?;
        capture_interval(&b)?;
        Ok(vec![b.named(kind)])
    },
    reader: |b| {
        Ok(sinex_source_core::binding::polled(driver(
            b.input.clone(),
            b.settings.host.clone(),
            media(b)?,
        )))
    },
    capture: |b, _context, stop| {
        let every = capture_interval(b)?;
        match media(b)? {
            "screen" => capture_screen(&b.input, every, stop),
            _ => capture_audio(&b.input, every, stop),
        }
        .map_err(|e| e.to_string())
    },
} }

#[cfg(test)]
mod tests;
