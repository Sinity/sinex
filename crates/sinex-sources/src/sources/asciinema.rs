//! asciinema terminal recordings (`<day>/<session>/session.cast`) and the
//! shell events Sinnix's capture logs beside them (`events.jsonl`), both on
//! `AppendFile`: a recording grows while its terminal is open.
//!
//! A cast's first line is its header: version 2 or 3, the start as epoch
//! seconds (`timestamp`), the size (`width`/`height` in v2, `term.cols`/`rows`
//! in v3), the command and environment. Each later line is `[time, code,
//! data]`: in v3 the time is the interval since the previous event, in v2 the
//! offset from the start. Each event cites its own array in the material.
//! Its one-based sequence counts recorded events, excluding comments.
//! Rendering and command interpretation happen after admission.
//!
//! `events.jsonl` lines become `terminal.reported`, the same type the live kitty
//! watcher writes: `type` is the event, `ts_ms` its time, `command` its command
//! line, `exit_code` its status, and the rest (with the recording's session)
//! is kept. `session.json` restates the header and the capture's own fields;
//! it is not read.
use crate::sources::fields;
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
    parser_version: 5,
    event_types: &["terminal.session", "terminal.output"],
    framer: sinex_source_core::Framer::incremental(cast_records).within_records(),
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
    // Cursors saved before individual events were counted resume at a
    // new suffix. They still carry the known session and clock.
    #[serde(default)]
    recording: String,
    #[serde(default)]
    sequence: u64,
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
        let text = std::str::from_utf8(record).record("cast record is not UTF-8")?;
        let first = text.trim_start();
        if first.is_empty() {
            return Ok((vec![], carry.clone()));
        }
        if first.starts_with('{') {
            return header(first.trim_end(), context);
        }
        event(first.trim_end(), carry, context)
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
    let recording = recording_id(context, line, 0);
    Ok((
        vec![CastEvent::Session(TerminalSession {
            host: context.manifest.details.str("host").map(str::to_owned),
            recording: recording.clone(),
            session: session.clone(),
            started_at,
            cols: size("width", "cols"),
            rows: size("height", "rows"),
            command: header.str("command").map(str::to_owned),
            header: Value::Object(header),
        })],
        Carry {
            recording,
            session,
            start_ns,
            version: version as u8,
            ..Carry::default()
        },
    ))
}

/// A recording can share its session label with another host or file.
/// The starting offset distinguishes a followed suffix from a complete cast.
fn recording_id(context: &RecordContext<'_>, header: &str, offset: u64) -> String {
    let mut hash = blake3::Hasher::new();
    for value in [
        context.manifest.details.str("host").unwrap_or_default(),
        context.path().unwrap_or_default(),
        header,
    ] {
        hash.update(&(value.len() as u64).to_le_bytes());
        hash.update(value.as_bytes());
    }
    hash.update(&offset.to_le_bytes());
    hash.finalize().to_hex().to_string()
}

fn event(
    line: &str,
    carry: &Carry,
    context: &RecordContext<'_>,
) -> Result<(Vec<CastEvent>, Carry), RecordError> {
    if carry.version != 2 && line.starts_with('#') {
        return Ok((vec![], carry.clone()));
    }
    let mut next = carry.clone();
    let known_clock = matches!(carry.version, 2 | 3);
    let offset = context.manifest.file_offset.unwrap_or_default();
    if !known_clock {
        if offset == 0 {
            return Err(RecordError::new("a cast event before its header"));
        }
        next.session = directory(context);
    }
    if next.recording.is_empty() {
        next.recording = recording_id(context, "", offset);
    }
    let (time, code, data): (&RawValue, String, &RawValue) =
        serde_json::from_str(line).record("a cast event is not [time, code, data]")?;
    let ns = query_language::number::Decimal::parse(time.get())
        .and_then(|t| t.scaled_i128(9))
        .record("invalid cast event time")?;
    if known_clock {
        next.elapsed_ns = if carry.version == 3 {
            carry
                .elapsed_ns
                .checked_add(ns)
                .record("cast elapsed time out of range")?
        } else {
            ns
        };
    }
    next.sequence = carry
        .sequence
        .checked_add(1)
        .record("cast sequence out of range")?;
    let started_at = carry
        .start_ns
        .map(|start| {
            Timestamp::from_unix_ns(
                start
                    .checked_add(next.elapsed_ns)
                    .record("cast event time out of range")?,
            )
            .record("cast event time out of range")
        })
        .transpose()?;
    let elapsed_ns = known_clock
        .then(|| i64::try_from(next.elapsed_ns).record("cast offset out of range"))
        .transpose()?;
    Ok((
        vec![CastEvent::Output(TerminalOutput {
            host: context.manifest.details.str("host").map(str::to_owned),
            recording: next.recording.clone(),
            session: next.session.clone(),
            sequence: next.sequence,
            code,
            time: time.get().to_owned(),
            started_at,
            elapsed_ns,
            data_json: data.get().to_owned(),
        })],
        next,
    ))
}

/// The array alone is the record, even if the newline arrives later.
/// The containing material retains whitespace and comments verbatim.
pub fn cast_records(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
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
    for (start, end) in &mut lines {
        let line = &bytes[*start..*end];
        let content = line.trim_ascii();
        if !content.is_empty() {
            *start += line.len() - line.trim_ascii_start().len();
            *end = *start + content.len();
        }
    }
    (lines, consumed)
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
