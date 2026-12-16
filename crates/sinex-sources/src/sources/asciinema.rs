//! asciinema terminal recordings (`<day>/<session>/session.cast`) and the
//! shell events Sinnix's capture logs beside them (`events.jsonl`), both on
//! `AppendFile`: a recording grows while its terminal is open.
//!
//! A cast's first line is its header: version 2 or 3, the start as epoch
//! seconds (`timestamp`), the size (`width`/`height` in v2, `term.cols`/`rows`
//! in v3), the command and environment. Each later line is `[time, code,
//! data]`: in v3 the time is the interval since the previous event, in v2 the
//! offset from the start. The cast stays whole as the material; its events
//! are framed into spans (`cast_spans`), one shell command each: a span
//! starts at a typed Enter (an `i` event holding a carriage return or a
//! newline), so it holds the command's output up to the next Enter. It also
//! ends at `SPAN_BYTES`, at a resize or the exit, and at a read boundary.
//! Each span is one `terminal.output` with its plain text and its start and
//! end; the span's record is its exact byte range, so the stream is
//! replayable from the material. The parser carries the start and the
//! running time across spans. The session ID is the capture's
//! `SINNIX_CAPTURE_SESSION_ID`, else the directory name.
//!
//! The command boundaries come from the cast itself, not from `events.jsonl`:
//! a span must be framed from its own material for replay, and
//! the cast's start is whole seconds, too coarse to place a command's events
//! by their clock time.
//!
//! `events.jsonl` lines become `terminal.reported`, the same type the live kitty
//! watcher writes: `type` is the event, `ts_ms` its time, `command` its command
//! line, `exit_code` its status, and the rest (with the recording's session)
//! is kept. `session.json` restates the header and the capture's own fields;
//! it is not read.
use crate::sources::fields;
use crate::sources::terminal_text::Escape;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use serde_json::{Map, Value};
use sinex_model::Class;
use sinex_model::Timestamp;
use sinex_model::event_types::machine::{TerminalOutput, TerminalSession};
use sinex_model::event_types::session::TerminalReport;
use sinex_model::json::JsonExt;
use sinex_source_core::RecordResult;
use sinex_source_core::discovery::{DiscoverySpec, Location};
use sinex_source_core::drivers::append_file::AppendFile;
use sinex_source_core::registry::{DeclaredSource, Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{Parser, RecordContext, RecordError};
use sinex_source_core::{Stateless, StatelessParser};
use std::path::PathBuf;

pub const CAST: SourceSpec = SourceSpec {
    name: "terminal.asciinema",
    intake: Intake::Input(Shape::AppendFile),
    expect: Expectation::continuous_days(2),
    purpose: "what terminals showed and what was typed, replayable",
    parser: "asciinema-cast",
    parser_version: 4,
    event_types: &["terminal.session", "terminal.output"],
    framer: sinex_source_core::Framer::incremental(cast_spans),
    ..SourceSpec::of_class(Class::Guarded)
};

pub const EVENTS: SourceSpec = SourceSpec {
    name: "terminal.capture-events",
    intake: Intake::Input(Shape::AppendFile),
    expect: Expectation::continuous_days(2),
    purpose: "shell commands around a terminal recording",
    parser: "terminal-capture-events",
    event_types: &["terminal.reported"],
    framer: sinex_source_core::Framer::incremental(complete_lines),
    ..SourceSpec::of_class(Class::Guarded)
};

sinex_model::payload_enum! {
    #[derive(Clone, Debug, PartialEq)]
    pub enum CastEvent {
        Session(TerminalSession),
        Output(TerminalOutput),
    }
}

/// The recording's session, start, format and the time of the last event.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Carry {
    pub session: String,
    pub start_ns: Option<i128>,
    pub version: u8,
    pub elapsed_ns: i128,
    // Append cursors survive parser upgrades. Before control state was
    // recorded each boundary started in plain text. Only replay from the
    // beginning can recover a control string already open at upgrade.
    #[serde(default)]
    output_escape: Escape,
    #[serde(default)]
    input_escape: Escape,
}

pub struct CastParser;

impl Parser for CastParser {
    type Record<'a> = &'a [u8];
    type Carry = Carry;
    type Payload = CastEvent;

    fn parse(
        &self,
        record: &&[u8],
        carry: &Carry,
        context: &RecordContext<'_>,
    ) -> Result<(Vec<CastEvent>, Carry), RecordError> {
        let text = std::str::from_utf8(record).record("cast span is not UTF-8")?;
        let first = text.trim_start();
        if first.is_empty() {
            return Ok((vec![], carry.clone()));
        }
        if first.starts_with('{') {
            return header(first.trim_end(), context);
        }
        span(text, carry, context)
    }
}

/// A cast's header line: the recording's `terminal.session`.
fn header(line: &str, context: &RecordContext<'_>) -> Result<(Vec<CastEvent>, Carry), RecordError> {
    let value: Value = serde_json::from_str(line).record("cast header is not JSON")?;
    let Value::Object(header) = value else {
        return Err(RecordError::new("a cast header is not an object"));
    };
    let version = header.u64("version").unwrap_or(0);
    if !matches!(version, 2 | 3) {
        return Err(RecordError::new(format!("cast version {version}")));
    }
    let session = header
        .get("env")
        .and_then(|e| e.get("SINNIX_CAPTURE_SESSION_ID"))
        .and_then(Value::as_str)
        .map(str::to_owned)
        .unwrap_or_else(|| directory(context));
    // Keep the source spelling until decimal conversion. An epoch expressed
    // as f64 already loses nanoseconds before multiplication.
    #[derive(Deserialize)]
    struct Clock<'a> {
        #[serde(borrow)]
        timestamp: Option<&'a RawValue>,
    }
    let clock: Clock<'_> = serde_json::from_str(line).record("invalid cast timestamp")?;
    let started_at = clock
        .timestamp
        .map(|t| fields::unix_seconds(t.get(), "timestamp"))
        .transpose()?;
    let start_ns = started_at.map(|t| t.unix_ns());
    let size = |v2: &str, v3: &str| {
        header
            .get(v2)
            .or_else(|| header.get("term").and_then(|t| t.get(v3)))
            .and_then(Value::as_i64)
    };
    Ok((
        vec![CastEvent::Session(TerminalSession {
            session: session.clone(),
            started_at,
            cols: size("width", "cols"),
            rows: size("height", "rows"),
            command: header.str("command").map(str::to_owned),
            header: Value::Object(header),
        })],
        Carry {
            session,
            start_ns,
            version: version as u8,
            ..Carry::default()
        },
    ))
}

/// A span of cast event lines: one `terminal.output`.
fn span(
    text: &str,
    carry: &Carry,
    context: &RecordContext<'_>,
) -> Result<(Vec<CastEvent>, Carry), RecordError> {
    let mut next = carry.clone();
    // Live follow can start after an unaccepted history. Without its
    // header a number could be a v2 offset or a v3 interval.
    let known_clock = matches!(carry.version, 2 | 3);
    if !known_clock {
        if context.manifest.file_offset.unwrap_or_default() == 0 {
            return Err(RecordError::new("a cast event before its header"));
        }
        next.session = directory(context);
    }
    let mut elapsed_ns = carry.elapsed_ns;
    let mut first_ns = None;
    let mut events = 0u32;
    let mut output = String::new();
    let mut input = String::new();
    let mut resize = None;
    let mut exit = None;
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || (carry.version != 2 && line.starts_with('#')) {
            continue;
        }
        let (time, code, data): (&RawValue, String, Value) =
            serde_json::from_str(line).record("a cast event is not [time, code, data]")?;
        let t_ns = query_language::number::Decimal::parse(time.get())
            .and_then(|t| t.scaled_i128(9))
            .record("invalid cast event time")?;
        elapsed_ns = if carry.version == 3 {
            elapsed_ns
                .checked_add(t_ns)
                .record("cast elapsed time out of range")?
        } else {
            t_ns
        };
        first_ns.get_or_insert(elapsed_ns);
        events += 1;
        let data = data.as_str().unwrap_or_default();
        match code.as_str() {
            "o" => next.output_escape.push(data, &mut output),
            "i" => next.input_escape.push(data, &mut input),
            "r" => resize = Some(data.to_owned()),
            "x" => exit = Some(data.to_owned()),
            _ => {}
        }
    }
    let Some(first_ns) = first_ns else {
        return Ok((vec![], carry.clone()));
    };
    let at = |ns: i128| {
        carry
            .start_ns
            .map(|start| {
                Timestamp::from_unix_ns(
                    start
                        .checked_add(ns)
                        .record("cast event time out of range")?,
                )
                .record("cast event time out of range")
            })
            .transpose()
    };
    let relative = |ns| {
        known_clock
            .then(|| i64::try_from(ns).record("cast offset out of range"))
            .transpose()
    };
    if known_clock {
        next.elapsed_ns = elapsed_ns;
    }
    Ok((
        vec![CastEvent::Output(TerminalOutput {
            session: next.session.clone(),
            started_at: at(first_ns)?,
            ended_at: at(elapsed_ns)?,
            first_ns: relative(first_ns)?,
            last_ns: relative(elapsed_ns)?,
            events,
            output,
            input,
            resize,
            exit,
        })],
        next,
    ))
}

/// The most cast bytes in one span.
const SPAN_BYTES: usize = 64 << 10;

/// Frame a cast into records: the header line alone, then spans of complete
/// event lines of at most `SPAN_BYTES` (a longer single line is a span
/// alone). A typed Enter starts a new span; a resize (`"r"`) or the exit
/// (`"x"`) ends one. An unfinished final array waits for more bytes.
pub fn cast_spans(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
    let (mut lines, mut consumed) = complete_lines(bytes);
    // The closing array delimiter proves completion even at a live read
    // boundary. A later newline is whitespace and emits no second event.
    let tail = &bytes[consumed..];
    if tail.trim_ascii_end().last() == Some(&b']')
        && serde_json::from_slice::<(&RawValue, String, &RawValue)>(tail).is_ok()
    {
        lines.push((consumed, bytes.len()));
        consumed = bytes.len();
    }
    let mut out = Vec::new();
    let mut open: Option<(usize, usize)> = None;
    for (s, e) in lines {
        let line = &bytes[s..e];
        let trimmed = line.trim_ascii_start();
        if trimmed.first() == Some(&b'{') {
            if let Some(span) = open.take() {
                out.push(span);
            }
            out.push((s, e));
            continue;
        }
        if is_enter(trimmed)
            && let Some(span) = open.take()
        {
            out.push(span);
        }
        let ends_span = memchr_code(trimmed);
        open = match open {
            Some((start, _)) if e - start > SPAN_BYTES => {
                out.push((start, s));
                Some((s, e))
            }
            Some((start, _)) => Some((start, e)),
            None => Some((s, e)),
        };
        if ends_span && let Some(span) = open.take() {
            out.push(span);
        }
    }
    if let Some(span) = open {
        out.push(span);
    }
    (out, consumed)
}

/// Whether a cast event line is a resize or the exit: `[t, "r", …]` or
/// `[t, "x", …]`, found without parsing the line.
fn memchr_code(line: &[u8]) -> bool {
    let Some(comma) = line.iter().position(|b| *b == b',') else {
        return false;
    };
    let rest = line[comma + 1..].trim_ascii_start();
    rest.starts_with(b"\"r\"") || rest.starts_with(b"\"x\"")
}

/// Whether a cast event line is typed input holding Enter: `[t, "i", data]`
/// with a carriage return or a newline in `data`. Only input lines are
/// parsed.
fn is_enter(line: &[u8]) -> bool {
    let Some(comma) = line.iter().position(|b| *b == b',') else {
        return false;
    };
    if !line[comma + 1..].trim_ascii_start().starts_with(b"\"i\"") {
        return false;
    }
    serde_json::from_slice::<(Value, String, String)>(line.trim_ascii_end())
        .is_ok_and(|(_, _, data)| data.contains(['\r', '\n']))
}

/// The recording's directory name, the session when the header names none.
fn directory(context: &RecordContext<'_>) -> String {
    context
        .path()
        .and_then(|p| p.rsplit('/').nth(1))
        .unwrap_or_default()
        .to_owned()
}

pub struct EventsParser;

impl StatelessParser for EventsParser {
    type Record<'a> = Map<String, Value>;
    type Payload = TerminalReport;

    fn parse(
        &self,
        row: &Map<String, Value>,

        context: &RecordContext<'_>,
    ) -> Result<Vec<TerminalReport>, RecordError> {
        let event = fields::text(row, "type")?;
        let received_at = fields::from_unix_ms(fields::int(row, "ts_ms")?)?;
        let text = |name: &str| row.str(name).map(str::to_owned);
        let mut extra = row.clone();
        for name in ["type", "ts_ms", "cwd", "command", "exit_code", "terminal"] {
            extra.remove(name);
        }
        extra.insert("session".into(), Value::String(directory(context)));
        Ok(vec![TerminalReport {
            received_at,
            terminal: text("terminal").unwrap_or_else(|| "capture".into()),
            event,
            window_id: None,
            execution: None,
            cwd: text("cwd"),
            cmdline: text("command"),
            exit_status: row.i64("exit_code"),
            title: None,
            output: None,
            extra,
        }])
    }
}

/// Complete lines only: a recording still being written ends mid-line.
fn complete_lines(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
    sinex_source_core::drivers::export_archive::Framing::Lines.frame(bytes, false)
}

pub fn driver(path: PathBuf, host: String, spec: &SourceSpec) -> AppendFile {
    AppendFile {
        path,
        host,
        framer: spec.framer,
    }
}

super::input_format! {
    /// `stage --parser asciinema PATH`: each recording directory under PATH, its cast
    /// and the capture's events beside it.
    pub FORMAT = "asciinema" {
    specs: [CAST, EVENTS],
    source: |b| {
        if b.source == CAST.name {
            Ok(Box::new(DeclaredSource { spec: CAST, parser: CastParser }))
        } else {
            Ok(Box::new(DeclaredSource { spec: EVENTS, parser: Stateless(EventsParser) }))
        }
    },
    discovery: DiscoverySpec::system(&[Location::new("capture", "asciinema")]),
    plan: |input, settings| {
        Ok(sinex_source_core::binding::files(input, true, |p| {
            p.file_name().is_some_and(|n| n == "session.cast" || n == "events.jsonl")
        },&settings.inputs)?
        .into_iter()
        .map(|f| {
            let spec =
                if f.file_name().is_some_and(|n| n == "session.cast") { &CAST } else { &EVENTS };
            sinex_source_core::binding::Binding::of(spec, &f, settings.clone())
        })
        .collect())
    },
    reader: |b| {
        let spec = if b.source == CAST.name { CAST } else { EVENTS };
        Ok(sinex_source_core::binding::appended(driver(
            b.input.clone(),
            b.settings.host.clone(),
            &spec,
        )))
    },
} }

#[cfg(test)]
mod tests;
