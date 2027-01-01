//! Explicit OCR imports preserve provider confidence scales and geometry.
use super::transcript::{Carry, identifier, optional_number, optional_string, required_string};
use serde_json::{Map, Value};
use sinex_model::Class;
use sinex_model::event_types::imported_text::{BoundingBox, OcrText};
use sinex_source_core::InputFormat;
use sinex_source_core::drivers::export_archive::Framing;
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{Parser, RecordContext, RecordError, RecordResult};

#[derive(Clone, Copy)]
pub enum Format {
    Json,
    Tsv,
    Text,
}
pub struct OcrParser {
    pub input: String,
    pub format: Format,
}

pub const fn spec(parser: &'static str, framing: Framing) -> SourceSpec {
    SourceSpec {
        name: "media.ocr-imports",
        intake: Intake::Input(Shape::ExportArchive),
        expect: Expectation::Export,
        purpose: "imported OCR text and geometry",
        parser,
        event_types: &["ocr.text"],
        framer: sinex_source_core::Framer::export(framing),
        ..SourceSpec::of_class(Class::Guarded)
    }
}
pub const JSON: SourceSpec = spec("ocr-json", Framing::Whole);
pub const TSV: SourceSpec = spec("ocr-tsv", Framing::Lines);
pub const TEXT: SourceSpec = spec("ocr-text", Framing::Lines);

impl OcrParser {
    fn parse_item(
        &self,
        record: &&[u8],
        carry: &Carry,
        context: &RecordContext<'_>,
    ) -> Result<(Vec<OcrText>, Carry), RecordError> {
        let text = std::str::from_utf8(record).record("OCR input is not UTF-8")?;
        let mut carry = carry.at(context);
        let mut payload = OcrText {
            input: super::transcript::input_identity(&self.input, context),
            ..Default::default()
        };
        let mut object = match self.format {
            Format::Text => {
                payload.text = text.trim_end_matches(['\r', '\n']).into();
                return Ok((
                    if payload.text.is_empty() {
                        vec![]
                    } else {
                        vec![payload]
                    },
                    carry,
                ));
            }
            Format::Json => {
                let mut object: Map<String, Value> =
                    serde_json::from_str(text).record("OCR object")?;
                for key in [
                    "engine",
                    "external_run",
                    "confidence_scale",
                    "coordinate_units",
                    "display",
                    "window",
                ] {
                    if !object.contains_key(key)
                        && let Some(value) = context.manifest.detail("file_metadata").get(key)
                    {
                        object.insert(key.into(), value.clone());
                    }
                }
                object
            }
            Format::Tsv => {
                let fields: Vec<String> = text
                    .trim_end_matches(['\r', '\n'])
                    .split('\t')
                    .map(str::to_owned)
                    .collect();
                if carry.header.is_none() {
                    for name in [
                        "level",
                        "page_num",
                        "block_num",
                        "par_num",
                        "line_num",
                        "word_num",
                        "left",
                        "top",
                        "width",
                        "height",
                        "conf",
                        "text",
                    ] {
                        if !fields.iter().any(|s| s == name) {
                            return Err(RecordError::new(format!(
                                "OCR TSV header is missing {name}"
                            )));
                        }
                    }
                    if fields
                        .iter()
                        .collect::<std::collections::BTreeSet<_>>()
                        .len()
                        != fields.len()
                    {
                        return Err(RecordError::new("duplicate OCR TSV column"));
                    }
                    carry.header = Some(fields);
                    return Ok((vec![], carry));
                }
                let header = carry.header.as_ref().expect("header checked");
                if fields.len() != header.len() {
                    return Err(RecordError::new("OCR TSV column count differs from header"));
                }
                let mut values: Map<String, Value> = header
                    .iter()
                    .cloned()
                    .zip(fields.into_iter().map(Value::String))
                    .collect();
                let level = tsv_unsigned(&mut values, "level")?;
                if !(1..=5).contains(&level) {
                    return Err(RecordError::new("unknown Tesseract hierarchy level"));
                }
                if level < 5 {
                    return Ok((vec![], carry));
                }
                for (from, to) in [
                    ("page_num", "page"),
                    ("block_num", "block"),
                    ("par_num", "paragraph"),
                    ("line_num", "line"),
                    ("word_num", "word"),
                ] {
                    let n = tsv_unsigned(&mut values, from)?;
                    values.insert(to.into(), Value::from(n));
                }
                for key in ["left", "top", "width", "height", "conf"] {
                    let text = required_string(&mut values, key)?;
                    let number: serde_json::Number =
                        text.parse().record_with(|| format!("invalid TSV {key}"))?;
                    if key == "conf" && number.as_i64() == Some(-1) {
                        continue;
                    }
                    values.insert(
                        if key == "conf" { "confidence" } else { key }.into(),
                        Value::Number(number),
                    );
                }
                values.insert("coordinate_units".into(), Value::String("pixels".into()));
                values.insert(
                    "confidence_scale".into(),
                    Value::String("tesseract-0-100".into()),
                );
                values.insert("engine".into(), Value::String("tesseract".into()));
                values
            }
        };
        payload.text = required_string(&mut object, "text")?;
        payload.provider_id = identifier(&mut object, "id")?;
        payload.external_run = optional_string(&mut object, "external_run")?;
        payload.engine = optional_string(&mut object, "engine")?;
        payload.display = optional_string(&mut object, "display")?;
        payload.window = optional_string(&mut object, "window")?;
        payload.confidence = optional_number(&mut object, "confidence")?;
        payload.confidence_scale = optional_string(&mut object, "confidence_scale")?;
        if payload.confidence.is_some() && payload.confidence_scale.is_none() {
            payload.confidence_scale = Some("provider".into());
        }
        payload.page = unsigned(&mut object, "page")?;
        payload.block = unsigned(&mut object, "block")?;
        payload.paragraph = unsigned(&mut object, "paragraph")?;
        payload.line = unsigned(&mut object, "line")?;
        payload.word = unsigned(&mut object, "word")?;
        if let Some(value) = object.remove("bbox").filter(|v| !v.is_null()) {
            let values = value
                .as_array()
                .filter(|v| v.len() == 4)
                .record("bbox must have left, top, width, height")?;
            for (key, value) in ["left", "top", "width", "height"].into_iter().zip(values) {
                if object.insert(key.into(), value.clone()).is_some() {
                    return Err(RecordError::new("duplicate bounding box coordinates"));
                }
            }
        }
        let left = optional_number(&mut object, "left")?;
        let top = optional_number(&mut object, "top")?;
        let width = optional_number(&mut object, "width")?;
        let height = optional_number(&mut object, "height")?;
        let units = optional_string(&mut object, "coordinate_units")?;
        payload.bounding_box = match (left, top, width, height) {
            (None, None, None, None) => {
                if let Some(units) = units {
                    object.insert("coordinate_units".into(), Value::String(units));
                }
                None
            }
            (Some(left), Some(top), Some(width), Some(height)) if width >= 0.0 && height >= 0.0 => {
                Some(BoundingBox {
                    left,
                    top,
                    width,
                    height,
                    units: units
                        .filter(|s| !s.is_empty())
                        .record("bounding box needs coordinate_units")?,
                })
            }
            _ => return Err(RecordError::new("incomplete or negative bounding box size")),
        };
        payload.extra = object;
        Ok((vec![payload], carry))
    }
}
fn unsigned(object: &mut Map<String, Value>, key: &str) -> Result<Option<u64>, RecordError> {
    match object.remove(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_u64()
            .map(Some)
            .record_with(|| format!("invalid {key}")),
    }
}
fn tsv_unsigned(object: &mut Map<String, Value>, key: &str) -> Result<u64, RecordError> {
    required_string(object, key)?
        .parse()
        .record_with(|| format!("invalid TSV {key}"))
}
pub const JSON_FORMAT: InputFormat = InputFormat {
    discovery: super::transcript::discovery::spec(false),
    discover: super::transcript::discovery::discover,
    plan: Some(|input, settings, walk| {
        super::transcript::discovery::plan(&JSON, input, settings, walk)
    }),
    reader: Some(|_, b| JSON.framer.archive_reader(b, |_| true)),
    ..crate::sources::declare(
        "ocr-json",
        || vec![&JSON],
        |b| {
            Ok(JSON.boxed(OcrParser {
                format: Format::Json,
                input: b.input.display().to_string(),
            }))
        },
    )
};

pub const TSV_FORMAT: InputFormat = InputFormat {
    discovery: super::transcript::discovery::spec(false),
    discover: super::transcript::discovery::discover,
    plan: Some(|input, settings, walk| {
        super::transcript::discovery::plan(&TSV, input, settings, walk)
    }),
    reader: Some(|_, b| TSV.framer.archive_reader(b, |_| true)),
    ..crate::sources::declare(
        "ocr-tsv",
        || vec![&TSV],
        |b| {
            Ok(TSV.boxed(OcrParser {
                format: Format::Tsv,
                input: b.input.display().to_string(),
            }))
        },
    )
};

pub const TEXT_FORMAT: InputFormat = InputFormat {
    discovery: super::transcript::discovery::spec(false),
    discover: super::transcript::discovery::discover,
    plan: Some(|input, settings, walk| {
        super::transcript::discovery::plan(&TEXT, input, settings, walk)
    }),
    reader: Some(|_, b| TEXT.framer.archive_reader(b, |_| true)),
    ..crate::sources::declare(
        "ocr-text",
        || vec![&TEXT],
        |b| {
            Ok(TEXT.boxed(OcrParser {
                format: Format::Text,
                input: b.input.display().to_string(),
            }))
        },
    )
};

#[cfg(test)]
mod tests;
impl Parser for OcrParser {
    type Record<'a> = &'a [u8];
    type Carry = Carry;
    type Payload = OcrText;
    fn parse(
        &self,
        record: &&[u8],
        carry: &Carry,
        context: &RecordContext<'_>,
    ) -> Result<(Vec<OcrText>, Carry), RecordError> {
        if !matches!(self.format, Format::Json) {
            return self.parse_item(record, carry, context);
        }
        let nested = record.iter().find(|byte| !byte.is_ascii_whitespace()) == Some(&b'{');
        let (records, defaults) = super::transcript::json_records(record, nested)?;
        let mut manifest = context.manifest.clone();
        manifest.details.insert("file_metadata".into(), defaults);
        let context = RecordContext {
            manifest: &manifest,
            ..*context
        };
        let mut output = Vec::with_capacity(records.len());
        for record in &records {
            let carry = Carry {
                member: Carry::default().at(&context).member,
                header: None,
            };
            output.extend(self.parse_item(&record.as_slice(), &carry, &context)?.0);
        }
        Ok((output, carry.clone()))
    }
}
