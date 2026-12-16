//! Google Fit (`Fit/All Data/<data source>.json`), on `ExportArchive`: each
//! file is one data source, and each element of its `Data Points` one
//! `health.record` of provider `google-fit` whose category is the point's
//! `dataTypeName`. The file (the data source) and the point's start and end
//! identify it. `fitValue` is kept as exported, one entry per field.
//! Hourly and daily figures are derived from these points (`health.hourly`,
//! `health.daily`); the parser never combines points.
use crate::sources::fields;
use serde_json::{Map, Value};
use sinex_model::Class;
use sinex_model::Timestamp;
use sinex_model::event_types::health::HealthRecord;
use sinex_source_core::drivers::export_archive::{ExportArchive, Framing, PART_BYTES};
use sinex_source_core::registry::{DeclaredSource, Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{
    Framer, RecordContext, RecordError, RecordResult, Stateless, StatelessParser,
};
use std::path::PathBuf;

pub const SPEC: SourceSpec = SourceSpec {
    name: "google.fit",
    intake: Intake::Input(Shape::ExportArchive),
    expect: Expectation::Export,
    purpose: "steps, activity, heart and location samples Fit recorded",
    parser: "google-fit",
    parser_version: 5,
    event_types: &["health.record"],
    framer: Framer::export(frame, Framing::JsonArray("/Data Points")),
    ..SourceSpec::of_class(Class::Guarded)
};

pub struct FitParser;

impl StatelessParser for FitParser {
    type Record<'a> = Map<String, Value>;
    type Payload = HealthRecord;

    fn parse(
        &self,
        point: &Map<String, Value>,
        context: &RecordContext<'_>,
    ) -> Result<Vec<HealthRecord>, RecordError> {
        let file = context
            .path()
            .and_then(|p| p.rsplit('/').next())
            .unwrap_or_default()
            .trim_end_matches(".json")
            .to_owned();
        // A bound the point does not carry stays unknown. One it carries
        // must be whole nanoseconds, as a number or as the decimal text
        // Google's JSON uses for 64-bit integers; anything else fails the
        // point at its own bytes instead of reading as zero.
        let bound = |name: &str| -> Result<Option<(i64, Timestamp)>, RecordError> {
            let nanos = match point.get(name) {
                None | Some(Value::Null) => return Ok(None),
                Some(Value::Number(n)) => n.as_i64(),
                Some(Value::String(text)) => text.parse().ok(),
                Some(_) => None,
            }
            .record_with(|| format!("{name} is not whole nanoseconds: {}", point[name]))?;
            let at = Timestamp::from_unix_ns(i128::from(nanos))
                .record_with(|| format!("{name} out of range"))?;
            Ok(Some((nanos, at)))
        };
        let start = bound("startTimeNanos")?;
        let end = bound("endTimeNanos")?;
        let category = fields::text(point, "dataTypeName")?;
        let mut values = Map::new();
        for (k, v) in point {
            if !matches!(
                k.as_str(),
                "startTimeNanos" | "endTimeNanos" | "dataTypeName"
            ) {
                values.insert(k.clone(), v.clone());
            }
        }
        Ok(vec![
            HealthRecord::new(
                "google-fit".into(),
                category,
                format!(
                    "{file}:{}:{}",
                    start.map_or(0, |(nanos, _)| nanos),
                    end.map_or(0, |(nanos, _)| nanos)
                ),
                start.map(|(_, at)| at),
                end.map(|(_, at)| at),
                None,
                values,
                vec![],
            )
            .record("invalid health record")?,
        ])
    }
}

pub fn source() -> DeclaredSource<Stateless<FitParser>> {
    DeclaredSource {
        spec: SPEC,
        parser: Stateless(FitParser),
    }
}

pub fn frame(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
    Framing::JsonArray("/Data Points").frame(bytes, true)
}

pub fn driver(path: PathBuf, host: String) -> ExportArchive {
    ExportArchive {
        path,
        host,
        select: |m| m.contains("/Fit/All Data/") && m.ends_with(".json"),
        framing: Framing::JsonArray("/Data Points"),
        part_bytes: PART_BYTES,
    }
}

#[cfg(test)]
mod tests;
