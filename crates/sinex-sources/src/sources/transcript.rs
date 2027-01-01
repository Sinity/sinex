//! Explicit transcript imports. Relative offsets are never arrival times.
use query_language::number::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, value::RawValue};
use sinex_model::event_types::imported_text::TranscriptCue;
use sinex_model::{Class, Timestamp};
use sinex_source_core::InputFormat;
use sinex_source_core::binding::Settings;
use sinex_source_core::drivers::export_archive::Framing;
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{Parser, RecordContext, RecordError, RecordResult};

/// Imports read all fields supplied by the file and run no models.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Options {}

impl Options {
    pub(super) fn from_settings(settings: &Settings) -> Result<Self, String> {
        if settings.options.is_null() {
            Ok(Self::default())
        } else {
            serde_json::from_value(settings.options.clone()).map_err(|error| error.to_string())
        }
    }
}

pub(super) mod discovery;
pub mod framing;

pub const CUE_FRAMING: Framing = Framing::Custom {
    name: "cue-blocks",
    frame: framing::frame,
};
const JSON_FRAMING: Framing = Framing::IndexedDocument {
    name: "transcript-cues",
    index: framing::json,
};
const WHISPER_FRAMING: Framing = Framing::IndexedDocument {
    name: "whisper-segments",
    index: framing::whisper,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format {
    Json,
    Whisper,
    Text,
    WebVtt,
    Srt,
}

pub const fn spec(parser: &'static str, framing: Framing) -> SourceSpec {
    SourceSpec {
        name: "media.transcripts",
        intake: Intake::Input(Shape::ExportArchive),
        expect: Expectation::Export,
        purpose: "imported timed speech text",
        parser,
        event_types: &["transcript.cue"],
        framer: sinex_source_core::Framer::export(framing),
        ..SourceSpec::of_class(Class::Guarded)
    }
}
pub const JSON: SourceSpec = SourceSpec {
    parser_version: 3,
    ..spec("transcript-json", JSON_FRAMING)
};
pub const WHISPER: SourceSpec = SourceSpec {
    parser_version: 3,
    ..spec("whisper-json", WHISPER_FRAMING)
};
pub const TEXT: SourceSpec = SourceSpec {
    parser_version: 3,
    ..spec("transcript-text", Framing::Lines)
};
pub const WEBVTT: SourceSpec = SourceSpec {
    parser_version: 3,
    ..spec("webvtt", CUE_FRAMING)
};
pub const SRT: SourceSpec = SourceSpec {
    parser_version: 3,
    ..spec("srt", CUE_FRAMING)
};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Carry {
    pub member: String,
    pub header: Option<Vec<String>>,
}
impl Carry {
    pub fn at(&self, context: &RecordContext<'_>) -> Self {
        let member = format!(
            "{}:{}:{}",
            context.manifest.path.as_deref().unwrap_or_default(),
            context.member.map_or("", |m| m.path.as_str()),
            context.manifest.detail("archive_member")
        );
        if self.member == member {
            self.clone()
        } else {
            Self {
                member,
                header: None,
            }
        }
    }
}

pub struct TranscriptParser {
    pub format: Format,
    pub input: String,
}
const DOCUMENT_DEFAULTS: &[&str] = &[
    "language",
    "model",
    "external_run",
    "recording_started_at",
    "confidence_scale",
];

impl TranscriptParser {
    fn parse_item(
        &self,
        record: &&[u8],
        carry: &Carry,
        context: &RecordContext<'_>,
    ) -> Result<(Vec<TranscriptCue>, Carry), RecordError> {
        let text = std::str::from_utf8(record).record("transcript is not UTF-8")?;
        let carry = carry.at(context);
        let mut payload = TranscriptCue {
            input: input_identity(&self.input, context),
            ..Default::default()
        };
        match self.format {
            Format::Json | Format::Whisper => {
                let (start, end) = if self.format == Format::Whisper {
                    ("start", "end")
                } else {
                    ("start_ms", "end_ms")
                };
                let raw: std::collections::HashMap<String, &serde_json::value::RawValue> =
                    serde_json::from_str(text).record("transcript object")?;
                let mut object = Map::new();
                for (key, value) in &raw {
                    if key != start && key != end {
                        object.insert(
                            key.clone(),
                            serde_json::from_str(value.get())
                                .record_with(|| format!("transcript field {key}"))?,
                        );
                    }
                }
                let defaults = context.manifest.detail("file_metadata").as_object();
                for &key in DOCUMENT_DEFAULTS {
                    if !object.contains_key(key)
                        && let Some(value) = defaults.and_then(|m| m.get(key))
                    {
                        object.insert(key.into(), value.clone());
                    }
                }
                payload.text = required_string(&mut object, "text")?;
                payload.provider_id = identifier(&mut object, "id")?;
                payload.speaker = optional_string(&mut object, "speaker")?;
                payload.language = optional_string(&mut object, "language")?;
                payload.model = optional_string(&mut object, "model")?;
                payload.external_run = optional_string(&mut object, "external_run")?;
                payload.confidence = optional_number(&mut object, "confidence")?;
                payload.confidence_scale = optional_string(&mut object, "confidence_scale")?;
                if payload.confidence.is_some() && payload.confidence_scale.is_none() {
                    payload.confidence_scale = Some("provider".into());
                }
                if self.format == Format::Whisper {
                    payload.start_seconds = decimal_text(raw.get(start).map(|v| v.get()))?;
                    payload.end_seconds = decimal_text(raw.get(end).map(|v| v.get()))?;
                }
                payload.start_ms = raw_offset(
                    raw.get(start).map(|v| v.get()),
                    self.format == Format::Whisper,
                )?;
                payload.end_ms = raw_offset(
                    raw.get(end).map(|v| v.get()),
                    self.format == Format::Whisper,
                )?;
                object.remove(start);
                object.remove(end);
                let recording_start = optional_string(&mut object, "recording_started_at")?
                    .map(|s| {
                        time::OffsetDateTime::parse(
                            &s,
                            &time::format_description::well_known::Rfc3339,
                        )
                        .map(Timestamp)
                        .record("invalid recording_started_at")
                    })
                    .transpose()?;
                // Whisper writes Python floats (3.4600000000000004), so a
                // written offset finer than a nanosecond rounds to the nearest
                // nanosecond and the cue records that it was rounded.
                let offset_ns = if self.format == Format::Whisper {
                    payload.start_seconds.as_deref().and_then(|text| {
                        let value = offset(text).ok()?;
                        let exact = value.exact_scaled_i128(9);
                        payload.at_rounded = exact.is_none();
                        exact.or_else(|| value.scaled_i128(9))
                    })
                } else {
                    payload.start_ms.map(|ms| i128::from(ms) * 1_000_000)
                };
                if let (Some(at), Some(ns)) = (recording_start, offset_ns) {
                    payload.at = at
                        .unix_ns()
                        .checked_add(ns)
                        .and_then(|ns| Timestamp::from_unix_ns(ns).ok());
                }
                payload.at_rounded &= payload.at.is_some();
                payload.extra = object;
            }
            Format::Text => {
                payload.text = text.trim_end_matches(['\r', '\n']).to_owned();
                if payload.text.is_empty() {
                    return Ok((vec![], carry));
                }
            }
            Format::WebVtt | Format::Srt => {
                let block = text
                    .trim_matches(['\r', '\n'])
                    .trim_start_matches('\u{feff}');
                let heading = block.lines().next().unwrap_or_default();
                let word = heading.split_ascii_whitespace().next().unwrap_or_default();
                if self.format == Format::WebVtt
                    && ((word == "WEBVTT"
                        && !block.lines().skip(1).any(|line| line.contains("-->")))
                        || word == "NOTE"
                        || matches!(heading.trim_end(), "STYLE" | "REGION"))
                {
                    return Ok((vec![], carry));
                }
                let mut lines = block.lines();
                let first = lines.next().record("empty cue")?;
                let timing = if first.contains("-->") {
                    first
                } else {
                    payload.provider_id = None;
                    payload
                        .extra
                        .insert("cue_id".into(), Value::String(first.into()));
                    lines.next().record("cue has no timing")?
                };
                let (start, end) = timing.split_once("-->").record("cue has no timing arrow")?;
                let mut end = end.split_whitespace();
                payload.start_ms = Some(cue_time(start.trim(), self.format == Format::Srt)?);
                payload.end_ms = Some(cue_time(
                    end.next().record("cue has no end")?,
                    self.format == Format::Srt,
                )?);
                let settings = end.collect::<Vec<_>>().join(" ");
                if !settings.is_empty() {
                    payload
                        .extra
                        .insert("cue_settings".into(), Value::String(settings));
                }
                payload.text = lines.collect::<Vec<_>>().join("\n");
            }
        }
        if let (Some(start), Some(end)) = (&payload.start_seconds, &payload.end_seconds)
            && offset(start)? > offset(end)?
        {
            return Err(RecordError::new("cue ends before it starts"));
        }
        if let (Some(start), Some(end)) = (payload.start_ms, payload.end_ms)
            && end < start
        {
            return Err(RecordError::new("cue ends before it starts"));
        }
        Ok((vec![payload], carry))
    }
}

pub fn optional_string(
    object: &mut Map<String, Value>,
    key: &str,
) -> Result<Option<String>, RecordError> {
    match object.remove(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s)),
        _ => Err(RecordError::new(format!("{key} must be text"))),
    }
}
pub fn required_string(object: &mut Map<String, Value>, key: &str) -> Result<String, RecordError> {
    optional_string(object, key)?.record_with(|| format!("missing {key}"))
}
pub fn identifier(
    object: &mut Map<String, Value>,
    key: &str,
) -> Result<Option<String>, RecordError> {
    match object.remove(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) if !s.is_empty() => Ok(Some(s)),
        Some(Value::Number(n)) if n.is_u64() || n.is_i64() => Ok(Some(n.to_string())),
        _ => Err(RecordError::new(format!("invalid {key}"))),
    }
}
pub fn optional_number(
    object: &mut Map<String, Value>,
    key: &str,
) -> Result<Option<f64>, RecordError> {
    match object.remove(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(n)) => n
            .as_f64()
            .filter(|n| n.is_finite())
            .map(Some)
            .record_with(|| format!("invalid {key}")),
        _ => Err(RecordError::new(format!("{key} must be numeric"))),
    }
}
fn raw_offset(value: Option<&str>, seconds: bool) -> Result<Option<u64>, RecordError> {
    match value {
        None | Some("null") => Ok(None),
        Some(text) if seconds => {
            decimal_text(Some(text))?;
            Ok(decimal_ms(text, 3).ok())
        }
        Some(text) => decimal_ms(text, 0).map(Some),
    }
}
/// Whisper seconds round to the nearest millisecond without floating point
/// arithmetic (`places` 3). Explicit millisecond fields (`places` 0) must be
/// integral.
pub fn decimal_ms(text: &str, places: u32) -> Result<u64, RecordError> {
    let value = offset(text)?;
    let scaled = if places == 0 {
        value.exact_scaled_i128(0)
    } else {
        value.scaled_i128(i64::from(places))
    }
    .ok_or_else(unrepresentable)?;
    u64::try_from(scaled).record("offset exceeds u64 milliseconds")
}
/// A nonnegative written offset, exactly as written.
fn offset(text: &str) -> Result<Decimal, RecordError> {
    Decimal::parse(text)
        .filter(|value| !value.is_negative())
        .ok_or_else(unrepresentable)
}
fn unrepresentable() -> RecordError {
    RecordError::new("offset cannot be represented at the requested precision")
}
fn cue_time(text: &str, srt: bool) -> Result<u64, RecordError> {
    let parts: Vec<_> = text.split(':').collect();
    if !(parts.len() == 3 || (!srt && parts.len() == 2)) {
        return Err(RecordError::new("invalid cue timestamp"));
    }
    let mut total = 0u64;
    for (index, part) in parts.iter().enumerate() {
        let last = index + 1 == parts.len();
        let value = if last {
            let (seconds, fraction) = part
                .split_once(if srt { ',' } else { '.' })
                .record("cue needs milliseconds")?;
            if fraction.len() != 3 || seconds.len() != 2 {
                return Err(RecordError::new("invalid cue seconds"));
            }
            decimal_ms(&format!("{seconds}.{fraction}"), 3)?
        } else {
            if part.len() < 2 || !part.bytes().all(|b| b.is_ascii_digit()) {
                return Err(RecordError::new("invalid cue time"));
            }
            part.parse::<u64>()
                .record("invalid cue time")?
                .checked_mul(1000)
                .record("cue time overflow")?
        };
        if (index > 0 || parts.len() == 2) && value >= 60_000 {
            return Err(RecordError::new("cue minute or second exceeds 59"));
        }
        total = total
            .checked_mul(60)
            .and_then(|n| n.checked_add(value))
            .record("cue time overflow")?;
    }
    Ok(total)
}

pub const JSON_FORMAT: InputFormat = InputFormat {
    discovery: discovery::spec(true),
    discover: discovery::discover,
    plan: Some(|input, settings, walk| discovery::plan(&JSON, input, settings, walk)),
    reader: Some(|_, b| JSON.framer.archive_reader(b, |_| true)),
    ..crate::sources::declare(
        "transcript-json",
        || vec![&JSON],
        |b| {
            Ok(JSON.boxed(TranscriptParser {
                format: Format::Json,
                input: b.input.display().to_string(),
            }))
        },
    )
};

pub const WHISPER_FORMAT: InputFormat = InputFormat {
    discovery: discovery::spec(true),
    discover: discovery::discover,
    plan: Some(|input, settings, walk| discovery::plan(&WHISPER, input, settings, walk)),
    reader: Some(|_, b| WHISPER.framer.archive_reader(b, |_| true)),
    ..crate::sources::declare(
        "whisper-json",
        || vec![&WHISPER],
        |b| {
            Ok(WHISPER.boxed(TranscriptParser {
                format: Format::Whisper,
                input: b.input.display().to_string(),
            }))
        },
    )
};

pub const TEXT_FORMAT: InputFormat = InputFormat {
    discovery: discovery::spec(true),
    discover: discovery::discover,
    plan: Some(|input, settings, walk| discovery::plan(&TEXT, input, settings, walk)),
    reader: Some(|_, b| TEXT.framer.archive_reader(b, |_| true)),
    ..crate::sources::declare(
        "transcript-text",
        || vec![&TEXT],
        |b| {
            Ok(TEXT.boxed(TranscriptParser {
                format: Format::Text,
                input: b.input.display().to_string(),
            }))
        },
    )
};

pub const WEBVTT_FORMAT: InputFormat = InputFormat {
    discovery: discovery::spec(true),
    discover: discovery::discover,
    plan: Some(|input, settings, walk| discovery::plan(&WEBVTT, input, settings, walk)),
    reader: Some(|_, b| WEBVTT.framer.archive_reader(b, |_| true)),
    ..crate::sources::declare(
        "webvtt",
        || vec![&WEBVTT],
        |b| {
            Ok(WEBVTT.boxed(TranscriptParser {
                format: Format::WebVtt,
                input: b.input.display().to_string(),
            }))
        },
    )
};

pub const SRT_FORMAT: InputFormat = InputFormat {
    discovery: discovery::spec(true),
    discover: discovery::discover,
    plan: Some(|input, settings, walk| discovery::plan(&SRT, input, settings, walk)),
    reader: Some(|_, b| SRT.framer.archive_reader(b, |_| true)),
    ..crate::sources::declare(
        "srt",
        || vec![&SRT],
        |b| {
            Ok(SRT.boxed(TranscriptParser {
                format: Format::Srt,
                input: b.input.display().to_string(),
            }))
        },
    )
};

#[cfg(test)]
mod tests;

impl Parser for TranscriptParser {
    type Record<'a> = &'a [u8];
    type Carry = Carry;
    type Payload = TranscriptCue;

    fn contextualize_hash(&self, hash: blake3::Hash, context: &RecordContext<'_>) -> blake3::Hash {
        let defaults = context.manifest.detail("file_metadata");
        if !matches!(self.format, Format::Json | Format::Whisper) || defaults.is_null() {
            return hash;
        }
        let mut reading = blake3::Hasher::new();
        reading.update(hash.as_bytes());
        reading.update(defaults.to_string().as_bytes());
        reading.finalize()
    }

    fn parse(
        &self,
        record: &&[u8],
        carry: &Carry,
        context: &RecordContext<'_>,
    ) -> Result<(Vec<TranscriptCue>, Carry), RecordError> {
        if matches!(self.format, Format::Json | Format::Whisper) {
            if context.manifest.detail("file_framing_failed").as_bool() == Some(true) {
                let index = if self.format == Format::Whisper {
                    framing::whisper(record)
                } else {
                    framing::json(record)
                };
                return Err(index.err().unwrap_or_else(|| {
                    RecordError::new("stored document has no usable cue index")
                }));
            }
            // Version 1 material has one stored location and several output
            // ordinals. Keep those locations when replaying it.
            if context.manifest.detail("framing").as_str() == Some("whole") {
                return self.parse_whole_document(record, carry, context);
            }
        }
        self.parse_item(record, carry, context)
    }
}

impl TranscriptParser {
    fn parse_whole_document(
        &self,
        record: &[u8],
        carry: &Carry,
        context: &RecordContext<'_>,
    ) -> Result<(Vec<TranscriptCue>, Carry), RecordError> {
        let (records, defaults) = json_records(record, self.format == Format::Whisper)?;
        let mut manifest = context.manifest.clone();
        manifest.details.insert("file_metadata".into(), defaults);
        let context = RecordContext {
            manifest: &manifest,
            ..*context
        };
        let mut output = Vec::with_capacity(records.len());
        for record in records {
            let carry = Carry {
                member: Carry::default().at(&context).member,
                header: None,
            };
            output.extend(self.parse_item(&record.as_slice(), &carry, &context)?.0);
        }
        Ok((output, carry.clone()))
    }
}

pub(super) fn json_records(
    bytes: &[u8],
    nested: bool,
) -> Result<(Vec<Vec<u8>>, Value), RecordError> {
    let (rows, defaults) = borrowed_json_records(bytes, nested)?;
    let defaults = if nested {
        let mut object = Map::new();
        for (key, value) in defaults {
            object.insert(
                key,
                serde_json::from_str(value.get()).record("imported JSON")?,
            );
        }
        Value::Object(object)
    } else {
        Value::Null
    };
    Ok((
        rows.into_iter()
            .map(|row| row.get().as_bytes().to_vec())
            .collect(),
        defaults,
    ))
}

type RawFields<'a> = std::collections::BTreeMap<String, &'a RawValue>;

fn borrowed_json_records(
    bytes: &[u8],
    nested: bool,
) -> Result<(Vec<&RawValue>, RawFields<'_>), RecordError> {
    let (rows, defaults) = if nested {
        let mut defaults: RawFields<'_> = serde_json::from_slice(bytes).record("imported JSON")?;
        let rows = defaults
            .remove("segments")
            .record("imported JSON needs segments")?;
        (
            serde_json::from_str::<Vec<&RawValue>>(rows.get()).record("imported JSON")?,
            defaults,
        )
    } else {
        (
            serde_json::from_slice::<Vec<&RawValue>>(bytes).record("imported JSON")?,
            RawFields::new(),
        )
    };
    Ok((rows, defaults))
}

fn decimal_text(value: Option<&str>) -> Result<Option<String>, RecordError> {
    match value {
        None | Some("null") => Ok(None),
        Some(text) if text.as_bytes().first().is_some_and(u8::is_ascii_digit) => {
            Ok(Some(text.into()))
        }
        _ => Err(RecordError::new("offset must be nonnegative")),
    }
}

/// An archive member is a separate imported input even when its provider reuses IDs.
pub(super) fn input_identity(input: &str, context: &RecordContext<'_>) -> String {
    if matches!(
        context.manifest.detail("source_container").as_str(),
        Some("zip" | "tar" | "tar-gzip")
    ) {
        serde_json::to_string(&(input, context.member.map(|member| member.path.as_str())))
            .expect("paths serialize")
    } else {
        input.into()
    }
}
