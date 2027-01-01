//! Screen and audio capture on the `Media` driver, run by `sinex-session`.
//! Screen capture takes a still of each output at an interval (`grim`, JPEG);
//! audio capture records fixed-length segments of the default source
//! (`pw-record`, 16 kHz mono, encoded to Opus with `ffmpeg` when it is
//! present). Each segment is one stored material and one `media.segment` event;
//! reading text from screens and speech from audio are derivations over those
//! events (the `screen-text` derivation in `sinexd`).
//!
//! A still or an audio segment that could not be taken (the program did not
//! start, exited with a failure, or wrote nothing) is published to the same
//! spool as a small gap segment holding what is known of the failure: one
//! stored material and one `capture.gap` event for that output and time.
//! Capture goes on with the other outputs and the next interval.
use serde_json::{Value, json};
use sinex_model::event_types::session::MediaSegment;
use sinex_model::json::JsonExt;
use sinex_model::{Class, InputRef, Timestamp};
#[cfg(test)]
use sinex_source_core::DeclaredSource;
use sinex_source_core::InputFormat;
use sinex_source_core::RecordResult;
use sinex_source_core::discovery::{
    CaptureOption, CaptureStream, CaptureValue, CapturedBy, DiscoverySpec,
};
use sinex_source_core::drivers::media::{self, Media, Recording};
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{RecordContext, RecordError};
use sinex_source_core::{Stateless, StatelessParser};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

pub const SPEC: SourceSpec = SourceSpec {
    name: "session.media",
    intake: Intake::Input(Shape::Media),
    expect: Expectation::continuous_days(2),
    purpose: "recall: what was on screen and said; screen text and transcripts",
    parser: "media-segment",
    parser_version: 3,
    event_types: &["media.segment", "capture.gap"],
    framer: sinex_source_core::Framer::MEDIA,
    // Whatever was on screen or within the microphone's reach.
    ..SourceSpec::of_class(Class::Guarded)
};

pub struct MediaParser;

sinex_model::payload_enum! {
    #[derive(Clone, Debug, PartialEq)]
    pub enum Captured {
        Segment(MediaSegment),
        Gap(sinex_model::event_types::capture::Gap),
    }
}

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
    type Payload = Captured;

    fn parse(
        &self,
        record: &&[u8],

        context: &RecordContext<'_>,
    ) -> Result<Vec<Captured>, RecordError> {
        let m = &context.manifest.details;
        let started_at =
            ts(m.get("started_ns").unwrap_or(&Value::Null)).record("segment has no start")?;
        let ended_at = ts(m.get("ended_ns").unwrap_or(&Value::Null)).unwrap_or(started_at);
        let s = |k: &str| m.str(k).map(str::to_owned);
        let n = |k: &str| m.u64(k).and_then(|v| u32::try_from(v).ok());
        if m.str("kind") == Some(GAP) {
            // The record is the failure as capture wrote it; the gap names
            // the stream, output and interval it left empty.
            serde_json::from_slice::<Value>(record).record("gap segment is not JSON")?;
            return Ok(vec![Captured::Gap(
                sinex_model::event_types::capture::Gap {
                    stream: format!(
                        "{}:{}:{}",
                        SPEC.name,
                        s("missing").record("gap segment names no kind of capture")?,
                        s("target").record("gap segment names no target")?
                    ),
                    start: Some(started_at),
                    end: Some(ended_at),
                    reason: s("reason").unwrap_or_else(|| "capture_failed".into()),
                    sequence: None,
                },
            )]);
        }
        Ok(vec![Captured::Segment(MediaSegment {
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
        })])
    }
}

/// The sidecar `kind` of a gap segment.
const GAP: &str = "gap";

/// Publish a gap segment: `missing` (`screen` or `audio`) could not be
/// captured for `target` over the interval, for the reason `failure` holds.
fn publish_gap(
    recording: Recording<'_>,
    missing: &str,
    target: &str,
    (start, end): (Timestamp, Timestamp),
    failure: &Value,
    reported: &mut Option<String>,
) -> std::io::Result<()> {
    // The unit's log says so once per distinct failure, not once per interval.
    let report = format!("{missing} capture of {target} failed: {failure}");
    if reported.as_ref() != Some(&report) {
        eprintln!("{report}; recording a gap for each interval it misses");
        *reported = Some(report);
    }
    write_gap(
        recording,
        missing,
        target,
        (start, end),
        "capture_failed",
        failure,
    )
}

/// The time before this capture in which none ran, then watching from now.
fn watching(
    clock: sinex_source_core::Clock,
    spool: &Path,
    missing: &str,
    target: &str,
) -> std::io::Result<sinex_source_core::drivers::live_stream::Watch> {
    media::watching(clock, spool, |start, end, reason| {
        write_gap(
            Recording::begin(spool)?,
            missing,
            target,
            (start, end),
            reason,
            &json!({}),
        )
    })
}

fn write_gap(
    recording: Recording<'_>,
    missing: &str,
    target: &str,
    (start, end): (Timestamp, Timestamp),
    reason: &str,
    failure: &Value,
) -> std::io::Result<()> {
    let partial = recording.partial("gap");
    std::fs::write(
        &partial,
        serde_json::to_vec(failure).expect("JSON serializes"),
    )?;
    recording.publish(
        "gap",
        json!({
            "kind": GAP, "missing": missing, "target": target, "reason": reason,
            "started_ns": start.unix_ns().to_string(), "ended_ns": end.unix_ns().to_string(),
            "media_type": "application/json",
        }),
    )?;
    Ok(())
}

// A failed command may never create these files. Report other errors
// without losing the original failure or abandoning a completed recording.
fn remove_temporary(path: &std::path::Path) {
    if let Err(e) = std::fs::remove_file(path)
        && e.kind() != std::io::ErrorKind::NotFound
    {
        eprintln!("failed to remove temporary capture file: {e}");
    }
}

/// What is known of a program that did not produce its output: how it ended
/// and what it wrote to standard error.
fn failure(
    program: &str,
    ended: &std::io::Result<std::process::ExitStatus>,
    errors: &Path,
) -> Value {
    use std::os::unix::process::ExitStatusExt;
    let stderr = std::fs::read(errors).unwrap_or_default();
    remove_temporary(errors);
    let mut failure = json!({"program": program, "stderr": String::from_utf8_lossy(&stderr)});
    match ended {
        Ok(status) => {
            failure["exit_status"] = json!(status.code());
            failure["signal"] = json!(status.signal());
        }
        Err(error) => failure["error"] = json!(error.to_string()),
    }
    failure
}

type Outputs<'a> =
    dyn Fn(&sinex_source_core::capture::CaptureStop) -> Vec<(String, u32, u32)> + Sync + 'a;

/// The programs screen capture runs, so a test can stand in for them.
pub(crate) struct ScreenPrograms<'a> {
    pub still: &'a std::ffi::OsStr,
    pub outputs: &'a Outputs<'a>,
}

pub fn driver(spool: PathBuf, host: String, kind: &str) -> Media {
    Media {
        staged: None,
        spool,
        input: InputRef {
            kind: "media".into(),
            locator: format!("sinex-session:{kind}"),
            host,
        },
    }
}

/// Outputs (monitors) and their pixel sizes, from Hyprland.
pub fn outputs(clock: sinex_source_core::Clock) -> Vec<(String, u32, u32)> {
    outputs_until(&sinex_source_core::capture::CaptureStop::new(clock, None))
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

/// Take a still of every output each `every`, until capture stops. Returns
/// the stills written. An output whose still fails gets a gap segment, and
/// the other outputs and later intervals are captured as usual.
pub(crate) fn capture_screen(
    spool: &Path,
    every: Duration,
    stop: &sinex_source_core::capture::CaptureStop,
    programs: &ScreenPrograms<'_>,
) -> std::io::Result<u64> {
    std::fs::create_dir_all(spool)?;
    let _watch = watching(stop.clock(), spool, "screen", "all")?;
    let mut n = 0;
    let mut reported = None;
    while !stop.stopped() {
        let tick = Instant::now();
        // Without Hyprland to name the outputs, one still of everything.
        let mut targets: Vec<(Option<String>, u32, u32)> = (programs.outputs)(stop)
            .into_iter()
            .map(|(n, w, h)| (Some(n), w, h))
            .collect();
        if targets.is_empty() {
            targets.push((None, 0, 0));
        }
        for (output, width, height) in targets {
            let recording = Recording::begin(spool)?;
            let at = stop.now();
            let partial = recording.partial("jpg");
            let errors = recording.partial("stderr");
            let mut grim = Command::new(programs.still);
            if let Some(o) = &output {
                grim.args(["-o", o]);
            }
            grim.args(["-t", "jpeg", "-q", "75"])
                .arg(&partial)
                .stderr(std::fs::File::create(&errors)?);
            let ended = match stop.status(&mut grim) {
                // Capture stopped before or while the still was taken.
                Ok(None) => {
                    remove_temporary(&partial);
                    remove_temporary(&errors);
                    break;
                }
                Ok(Some(status)) => Ok(status),
                Err(error) => Err(error),
            };
            if !ended.as_ref().is_ok_and(|status| status.success()) || !partial.exists() {
                remove_temporary(&partial);
                if stop.stopped() {
                    remove_temporary(&errors);
                    break;
                }
                publish_gap(
                    recording,
                    "screen",
                    output.as_deref().unwrap_or("all"),
                    (at, at),
                    &failure(&programs.still.to_string_lossy(), &ended, &errors),
                    &mut reported,
                )?;
                continue;
            }
            remove_temporary(&errors);
            recording.publish(
                "jpg",
                json!({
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
    let _watch = watching(stop.clock(), spool, "audio", "default")?;
    let mut n = 0;
    let mut reported = None;
    while !stop.stopped() {
        let recording = Recording::begin(spool)?;
        let start = stop.now();
        let wav = recording.partial("wav");
        let mut command = Command::new("pw-record");
        command
            .args(["--rate", "16000", "--channels", "1", "--format", "s16"])
            .arg(&wav)
            .stdin(Stdio::null())
            .stdout(Stdio::null());
        let errors = recording.partial("stderr");
        command.stderr(std::fs::File::create(&errors)?);
        let ended = match stop.spawn(&mut command) {
            Ok(None) => {
                remove_temporary(&errors);
                break;
            }
            Ok(Some(mut child)) => {
                stop.wait(segment);
                child.interrupt();
                child.wait()
            }
            // The recorder could not start: the interval is lost all the same.
            Err(error) => {
                stop.wait(segment);
                Err(error)
            }
        };
        let end = stop.now();
        if !wav.exists() {
            if stop.stopped() && ended.is_ok() {
                remove_temporary(&errors);
                break;
            }
            publish_gap(
                recording,
                "audio",
                "default",
                (start, end),
                &failure("pw-record", &ended, &errors),
                &mut reported,
            )?;
            continue;
        }
        remove_temporary(&errors);
        let (ext, mime) = if encode {
            let ogg = recording.partial("ogg");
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
                // The recording is the only copy until the encoding and its
                // directory entry are durable.
                std::fs::File::open(&ogg)?.sync_all()?;
                std::fs::File::open(spool)?.sync_all()?;
                std::fs::remove_file(&wav)?;
                ("ogg", "audio/ogg")
            } else {
                remove_temporary(&ogg);
                ("wav", "audio/wav")
            }
        } else {
            ("wav", "audio/wav")
        };
        recording.publish(
            ext,
            json!({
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

/// `stage --parser media SPOOL`: screen stills (option `kind: screen`, every
/// `every` seconds, 60 by default) or audio segments (`kind: audio`,
/// `segment` seconds each, 300 by default), captured into SPOOL.
pub const FORMAT: InputFormat = InputFormat {
    discovery: DiscoverySpec {
        captured_by: CapturedBy::Session,
        streams: &[
            CaptureStream {
                spool: "screen",
                options: &[CaptureOption {
                    name: "kind",
                    value: CaptureValue::Text("screen"),
                }],
                capabilities: &["wayland", "grim"],
            },
            CaptureStream {
                spool: "audio",
                options: &[CaptureOption {
                    name: "kind",
                    value: CaptureValue::Text("audio"),
                }],
                capabilities: &["pipewire", "pw-record"],
            },
        ],
        ..DiscoverySpec::DEFAULT
    },
    plan: Some(|spool, settings, _| {
        let b = sinex_source_core::binding::Binding::of(&SPEC, spool, settings.clone());
        let kind = media(&b)?;
        capture_interval(&b)?;
        Ok(vec![b.named(kind)])
    }),
    reader: Some(|_, b| {
        Ok(sinex_source_core::binding::polled(driver(
            b.input.clone(),
            b.settings.host.clone(),
            media(b)?,
        )))
    }),
    capture: Some(|b, _context, stop| {
        let every = capture_interval(b)?;
        match media(b)? {
            "screen" => capture_screen(
                &b.input,
                every,
                stop,
                &ScreenPrograms {
                    still: "grim".as_ref(),
                    outputs: &outputs_until,
                },
            ),
            _ => capture_audio(&b.input, every, stop),
        }
        .map_err(|e| e.to_string())
    }),
    ..crate::sources::declare(
        "media",
        || vec![&SPEC],
        |_b| Ok(SPEC.boxed(Stateless(MediaParser))),
    )
};

#[cfg(test)]
mod tests;
