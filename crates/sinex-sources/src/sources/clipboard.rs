//! The Wayland clipboard and primary selection. `wl-paste --watch <command>`
//! runs `<command>` with the new content on its standard input each time the
//! selection changes; the command (`sinex-session clipboard-frame`) prints one
//! JSON line describing it, and capture spools those lines on `LiveStream`.
//!
//! An owner can mark content secret with the `x-kde-passwordManagerHint` type
//! (password managers do); its content is then not read, only that a secret
//! was copied.
use base64::Engine;
use serde_json::{Map, Value, json};
use sinex_model::event_types::session::ClipboardCopied;
use sinex_model::json::JsonExt;
use sinex_model::{Class, InputRef};
use sinex_source_core::InputFormat;
use sinex_source_core::RecordError;
use sinex_source_core::RecordResult;
use sinex_source_core::discovery::{
    CaptureOption, CaptureStream, CaptureValue, CapturedBy, DiscoverySpec,
};
use sinex_source_core::drivers::live_stream::{self, LiveStream, Rotation, SpoolWriter};
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{Stateless, StatelessParser};
use std::ffi::OsString;
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

pub const SPEC: SourceSpec = SourceSpec {
    name: "desktop.clipboard",
    intake: Intake::Input(Shape::LiveStream),
    expect: Expectation::continuous_days(2),
    purpose: "recall: what was copied where",
    parser: "wl-clipboard",
    // 4 and 5 belong to the lake lane (`sinnix_lake`).
    parser_version: 7,
    event_types: &["clipboard.copied", "capture.gap"],
    framer: sinex_source_core::Framer::LINES,
    // Anything the operator copies, passwords included unless marked secret.
    ..SourceSpec::of_class(Class::Guarded)
};

const SECRET_HINT: &str = "x-kde-passwordManagerHint";

/// The type `wl-paste` reads when none is asked for: text when offered.
fn chosen(types: &[String]) -> Option<String> {
    types
        .iter()
        .find(|t| t.starts_with("text/plain"))
        .or_else(|| types.iter().find(|t| t.starts_with("text/")))
        .or_else(|| types.first())
        .cloned()
}

/// Types offered for `selection` now.
pub fn types(selection: &str) -> Vec<String> {
    let mut command = Command::new("wl-paste");
    if selection == "primary" {
        command.arg("--primary");
    }
    command
        .arg("--list-types")
        .stderr(Stdio::null())
        .output()
        .map(|o| {
            String::from_utf8_lossy(&o.stdout)
                .lines()
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

/// The line `clipboard-frame` prints for `content`.
pub fn frame(selection: &str, types: &[String], content: &[u8]) -> Vec<u8> {
    let secret = types.iter().any(|t| t == SECRET_HINT);
    let mut v = json!({"selection": selection, "types": types, "secret": secret});
    if !secret {
        v["mime"] = json!(chosen(types));
        match std::str::from_utf8(content) {
            Ok(text) => v["text"] = json!(text),
            Err(_) => {
                v["content_b64"] = json!(base64::engine::general_purpose::STANDARD.encode(content))
            }
        }
    }
    serde_json::to_vec(&v).expect("JSON serializes")
}

/// `sinex-session clipboard-frame`: read the content `wl-paste --watch` gives
/// on standard input and print its frame.
pub fn print_frame(selection: &str) -> std::io::Result<()> {
    let mut content = Vec::new();
    std::io::stdin().read_to_end(&mut content)?;
    let types = types(selection);
    let mut line = frame(selection, &types, &content);
    line.push(b'\n');
    use std::io::Write;
    let mut out = std::io::stdout().lock();
    out.write_all(&line)?;
    out.flush()
}

/// Spool changes of `selection` until stopped (or `wl-paste` ends).
/// `helper` is the command that prints a frame (`sinex-session
/// clipboard-frame --selection <selection>`).
pub fn capture(
    selection: &str,
    helper: &[OsString],
    spool: &Path,
    stop: &sinex_source_core::capture::CaptureStop,
) -> std::io::Result<u64> {
    let mut writer = SpoolWriter::open_unwatched(stop.clock(), spool, Rotation::default())?;
    let mut command = Command::new("wl-paste");
    if selection == "primary" {
        command.arg("--primary");
    }
    command
        .arg("--watch")
        .args(helper)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let Some(mut child) = stop.spawn(&mut command)? else {
        return Ok(0);
    };
    let mut stdout = BufReader::new(child.stdout().expect("piped stdout"));
    // `wl-paste` prints the current selection once it watches.
    if !stdout.fill_buf()?.is_empty() {
        writer.watching()?;
    }
    let n = live_stream::capture_lines(stdout, &mut writer, Duration::from_secs(1))?;
    child.wait()?;
    Ok(n)
}

pub struct ClipboardParser;

impl StatelessParser for ClipboardParser {
    type Record<'a> = live_stream::Captured;
    type Payload = ClipboardCopied;

    fn parse(
        &self,
        record: &live_stream::Captured,

        _context: &sinex_source_core::RecordContext<'_>,
    ) -> Result<Vec<ClipboardCopied>, RecordError> {
        let received_at = record.received;
        let f: Map<String, Value> =
            serde_json::from_slice(&record.bytes).record("not a clipboard frame")?;
        let secret = f.bool("secret").unwrap_or(false);
        let content: Option<Vec<u8>> = match (f.get("text"), f.get("content_b64")) {
            (Some(Value::String(t)), _) => Some(t.as_bytes().to_vec()),
            (_, Some(Value::String(b))) => Some(
                base64::engine::general_purpose::STANDARD
                    .decode(b)
                    .record("content is not base64")?,
            ),
            _ => None,
        };
        let mime_type = f.str("mime").map(str::to_owned);
        let text = f
            .str("text")
            .filter(|text| {
                !text.contains('\0') && mime_type.as_deref().is_none_or(|m| m.starts_with("text/"))
            })
            .map(str::to_owned);
        Ok(vec![ClipboardCopied {
            captured_by: sinex_model::event_types::session::CaptureProgram::Sinex,
            received_at,
            selection: f.str("selection").unwrap_or("clipboard").to_owned(),
            mime_types: f.array("types").map(|xs| {
                xs.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            }),
            mime_type,
            text,
            bytes: content.as_ref().map(|c| c.len() as u64),
            content_hash: content
                .as_ref()
                .map(|c| blake3::hash(c).to_hex().to_string()),
            sha256: None,
            window: None,
            imported_from: None,
            secret,
            extra: Map::new(),
        }])
    }
}

pub fn driver(spool: PathBuf, host: String, selection: &str) -> LiveStream {
    LiveStream::new(
        spool,
        InputRef {
            kind: "wayland".into(),
            locator: format!("wayland:{selection}"),
            host,
        },
    )
}

/// The selection a binding captures: the `selection` option, `clipboard` by
/// default.
fn selection(b: &sinex_source_core::binding::Binding) -> &'static str {
    match b.settings.option("selection") {
        Some("primary") => "primary",
        _ => "clipboard",
    }
}

/// `stage --parser clipboard SPOOL`: the clipboard (or, with the option
/// `selection: primary`, the primary selection), captured into SPOOL. The
/// frame printer is this program's own `clipboard-frame` command.
pub const FORMAT: InputFormat = InputFormat {
    discovery: DiscoverySpec {
        captured_by: CapturedBy::Session,
        capabilities: &["wayland", "wl-paste"],
        streams: &[
            CaptureStream {
                spool: "clipboard",
                options: &[CaptureOption {
                    name: "selection",
                    value: CaptureValue::Text("clipboard"),
                }],
                capabilities: &[],
            },
            CaptureStream {
                spool: "primary",
                options: &[CaptureOption {
                    name: "selection",
                    value: CaptureValue::Text("primary"),
                }],
                capabilities: &[],
            },
        ],
        ..DiscoverySpec::DEFAULT
    },
    plan: Some(|spool, settings, _| {
        Ok(sinex_source_core::binding::single(&SPEC, spool, settings)
            .into_iter()
            .map(|b| {
                let s = selection(&b);
                b.named(s)
            })
            .collect())
    }),
    reader: Some(|_, b| {
        Ok(sinex_source_core::binding::polled(driver(
            b.input.clone(),
            b.settings.host.clone(),
            selection(b),
        )))
    }),
    capture: Some(|b, _context, stop| {
        let s = selection(b);
        let exe = std::env::current_exe().map_err(|e| e.to_string())?;
        let helper: Vec<OsString> = vec![
            exe.into(),
            "clipboard-frame".into(),
            "--selection".into(),
            s.into(),
        ];
        capture(s, &helper, &b.input, stop).map_err(|e| e.to_string())
    }),
    ..crate::sources::declare(
        "clipboard",
        || vec![&SPEC],
        |_b| Ok(SPEC.boxed(Stateless(ClipboardParser))),
    )
};

#[cfg(test)]
mod tests;
