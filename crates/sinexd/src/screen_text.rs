//! Text read from screen segments (`screen.text`): a per-event derivation over
//! `media.segment` events that reads each screen still's stored bytes with a
//! local OCR engine (Tesseract), at idle priority. It runs in the derivation runner like any
//! other derivation; it lives here rather than in `sinex-derivations` because it
//! runs a local tool. Without the engine it is not registered, and the daemon
//! says so once.
//!
//! Speech from audio segments needs a local speech-to-text engine; audio
//! segments produce nothing here.
use crate::{Error, Result};
use sinex_derivations::{Env, Input, PerEvent, Reads};
use sinex_model::event_types::session::ScreenText as ScreenTextPayload;
use sinex_model::{Class, Event, Origin, ReadingOrder};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// The engine's version line, recorded with each output.
pub(crate) fn engine() -> Result<String> {
    let out = Command::new("tesseract")
        .arg("--version")
        .output()
        .map_err(|e| Error::from(e).within("tesseract is not available"))?;
    if !out.status.success() {
        return Err(Error::internal(format!(
            "tesseract --version exited with {}",
            out.status
        )));
    }
    let text =
        String::from_utf8_lossy(&out.stdout).to_string() + &String::from_utf8_lossy(&out.stderr);
    Ok(text.lines().next().unwrap_or("tesseract").trim().to_owned())
}

/// How long the engine may read one still of `len` bytes: the document
/// reader's policy, a minute plus ten seconds per MiB. A reader still running
/// after that is stuck on this still, and the segment is a failed input.
fn ocr_time(len: usize) -> Duration {
    crate::document_text::pdf_time(len)
}

fn ocr(image: &[u8], languages: &str, stop: &AtomicBool) -> Result<String> {
    // At idle priority: reading text off stills is background work and must
    // not take the machine from the operator.
    let command = [
        "nice",
        "-n",
        "19",
        "tesseract",
        "{input}",
        "{output}",
        "-l",
        languages,
        "--psm",
        "3",
    ];
    read_within(image, &command, ocr_time(image.len()), stop)
}

/// Runs `command` on `image` in its own process group, with `{input}` and
/// `{output}` replaced by file paths (the engine appends `.txt` to the
/// output). Input and output are files, so waiting never depends on draining
/// a pipe. The group is stopped and reaped at the deadline or when `stop` is
/// set, and the input fails rather than reading as empty text.
fn read_within(
    image: &[u8],
    command: &[&str],
    limit: Duration,
    stop: &AtomicBool,
) -> Result<String> {
    let dir = tempfile::tempdir()?;
    let input = dir.path().join("still");
    let output = dir.path().join("text");
    std::fs::write(&input, image)?;
    let args: Vec<std::ffi::OsString> = command
        .iter()
        .map(|arg| match *arg {
            "{input}" => input.clone().into_os_string(),
            "{output}" => output.clone().into_os_string(),
            other => other.into(),
        })
        .collect();
    let (program, args) = args.split_first().expect("a command");
    let mut child = sinex_process::Child::spawn(
        Command::new(program)
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null()),
    )
    .map_err(|e| Error::from(e).within("tesseract"))?;
    let control = child.control();
    let waiter = std::thread::spawn(move || child.wait());
    let deadline = Instant::now() + limit;
    while !waiter.is_finished() {
        let stopped = stop.load(Ordering::Relaxed);
        if stopped || Instant::now() >= deadline {
            control.kill();
            match waiter.join() {
                Ok(Ok(_)) => {}
                Ok(Err(error)) => return Err(Error::from(error).within("reaping tesseract")),
                Err(_) => return Err(Error::internal("the OCR waiter panicked during shutdown")),
            }
            return Err(Error::internal(if stopped {
                "the OCR engine was stopped at shutdown".to_owned()
            } else {
                format!(
                    "the OCR engine did not finish a {} byte still within {} s",
                    image.len(),
                    limit.as_secs()
                )
            }));
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    // A panic payload may include the input or the OCR output.
    let Ok(status) = waiter.join() else {
        return Err(Error::internal("the OCR waiter panicked"));
    };
    let status = status.map_err(|e| Error::from(e).within("tesseract"))?;
    if !status.success() {
        return Err(Error::internal(format!("tesseract exited with {status}")));
    }
    let text = std::fs::read(output.with_extension("txt"))
        .map_err(|e| Error::from(e).within("tesseract output"))?;
    String::from_utf8(text)
        .map(|text| text.trim().to_owned())
        .map_err(|error| {
            Error::internal(format!(
                "tesseract returned text that is not UTF-8: {error}"
            ))
        })
}

fn text_for(
    segment: &sinex_model::event_types::session::MediaSegment,
    engine: Option<&str>,
    read_image: impl FnOnce() -> Result<String>,
) -> Result<(String, String)> {
    if let Some(text) = &segment.accessibility_text {
        return Ok(("accessibility".into(), text.clone()));
    }
    let engine = engine
        .ok_or_else(|| Error::internal("accessibility unavailable and no local OCR engine"))?;
    Ok((engine.into(), read_image()?))
}

/// Screen text, bound to the engine found at start and the configured
/// languages.
pub(crate) struct ScreenText {
    pub engine: Option<String>,
    /// The engine's `-l` argument (`eng+pol`).
    pub languages: String,
    /// Set at shutdown; stops a running engine.
    pub stop: Arc<AtomicBool>,
}

impl PerEvent for ScreenText {
    const NAME: &'static str = "screen-text";
    /// Bump when the reading of a segment changes (engine, languages, options).
    const VERSION: u32 = 4;
    const INPUTS: &'static [&'static str] = &["media.segment"];
    const OUTPUTS: &'static [&'static str] = &["screen.text"];
    const READS: Reads = Reads::Material;

    fn version(&self) -> u32 {
        let definition = format!(
            "{}:{}:{:?}:{}",
            Self::NAME,
            Self::VERSION,
            self.engine,
            self.languages
        );
        let hash = blake3::hash(definition.as_bytes());
        (u32::from_le_bytes(hash.as_bytes()[..4].try_into().expect("four bytes")) >> 2) + 1
    }

    fn reads_for(&self, event: &Event) -> Reads {
        if event.payload.get("kind").and_then(|v| v.as_str()) == Some("screen")
            && event
                .payload
                .get("accessibility_text")
                .and_then(|text| text.as_str())
                .is_none()
            && self.engine.is_some()
        {
            Self::READS
        } else {
            Reads::Nothing
        }
    }

    fn derive(
        &self,
        input: Input<'_>,
        _: &Env,
    ) -> std::result::Result<Vec<Event>, sinex_derivations::ComputationError> {
        self.read_events(input).map_err(Into::into)
    }
}

impl ScreenText {
    fn read_events(&self, input: Input<'_>) -> Result<Vec<Event>> {
        let segment = input.event;
        if segment.payload.get("kind").and_then(|k| k.as_str()) != Some("screen") {
            return Ok(Vec::new());
        }
        let metadata = segment
            .payload_as::<sinex_model::event_types::session::MediaSegment>()
            .ok_or_else(|| Error::internal("not a valid media segment"))?;
        let (engine, text) = text_for(&metadata, self.engine.as_deref(), || {
            ocr(
                input
                    .bytes
                    .ok_or_else(|| Error::internal("the screen still's bytes were not read"))?,
                &self.languages,
                &self.stop,
            )
        })?;
        let started_at = metadata.started_at;
        let payload = ScreenTextPayload {
            segment: segment.id.to_string(),
            started_at,
            engine,
            text,
        };
        let mut hasher = blake3::Hasher::new();
        hasher.update(
            serde_json::to_string(&payload)
                .expect("serializes")
                .as_bytes(),
        );
        hasher.update(segment.id.0.as_bytes());
        let event = Event::build(
            &payload,
            Self::NAME,
            Origin::Derived {
                parents: vec![segment.id],
            },
            // The runner sets the reading order from the version and the
            // input's commit position.
            ReadingOrder(0),
            *hasher.finalize().as_bytes(),
            // A segment's text is as private as the segment.
            segment.class.max(Class::Guarded),
        )?;
        Ok(vec![event])
    }
}

#[cfg(test)]
mod tests;
