//! Google Location History (`Location History/Location History.json` in older
//! Takeouts, `Records.json` in newer ones), on `ExportArchive`: each element of
//! `locations` is one fix, a `location.sample`. Times are `timestampMs` (epoch
//! milliseconds as text) or `timestamp` (RFC 3339); coordinates are degrees ×
//! 10⁷. A later Takeout restates the same fixes, which admission recognizes by
//! device and instant.
use crate::sources::fields;
use serde_json::{Map, Value};
use sinex_model::Class;
use sinex_model::event_types::account::LocationSample;
use sinex_model::json::JsonExt;
use sinex_source_core::drivers::export_archive::Framing;
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{Framer, RecordError, RecordResult, StatelessParser};

pub const SPEC: SourceSpec = SourceSpec {
    name: "google.location-history",
    intake: Intake::Input(Shape::ExportArchive),
    expect: Expectation::Export,
    purpose: "where the operator was",
    parser: "google-location-history",
    event_types: &["location.sample"],
    framer: Framer::export(Framing::JsonArray("/locations")),
    ..SourceSpec::of_class(Class::Guarded)
};

pub struct LocationParser;

impl StatelessParser for LocationParser {
    type Record<'a> = Map<String, Value>;
    type Payload = LocationSample;

    fn parse(
        &self,
        fix: &Map<String, Value>,
        _context: &sinex_source_core::RecordContext<'_>,
    ) -> Result<Vec<LocationSample>, RecordError> {
        let mut fix = fields::BorrowedRow::new(fix);
        // Both clock names belong to the format, even when the older one wins.
        let ms = fix.read("timestampMs", Map::get);
        let at = fix.read("timestamp", |row, name| match ms {
            Some(Value::String(ms)) => {
                fields::from_unix_ms(ms.parse().record_with(|| format!("timestampMs {ms:?}"))?)
            }
            Some(Value::Number(n)) => {
                fields::from_unix_ms(n.as_i64().record("timestampMs out of range")?)
            }
            _ => fields::rfc3339(&fields::text(row, name)?),
        })?;
        let e7 = |row: &Map<String, Value>, name: &str| -> Result<f64, RecordError> {
            row.i64(name)
                .map(|v| v as f64 / 1e7)
                .record_with(|| format!("fix without {name}"))
        };
        let device = fix.read("deviceTag", Map::get).map(|d| match d {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        });
        Ok(vec![LocationSample {
            provider: "google".into(),
            device,
            at,
            latitude: fix.read("latitudeE7", e7)?,
            longitude: fix.read("longitudeE7", e7)?,
            accuracy_m: fix.read("accuracy", JsonExt::f64),
            altitude_m: fix.read("altitude", JsonExt::f64),
            velocity_mps: fix.read("velocity", JsonExt::f64),
            heading_deg: fix.read("heading", JsonExt::f64),
            activity: fix.read("activity", Map::get).cloned(),
            extra: fix.rest(),
        }])
    }
}

pub fn select(m: &str) -> bool {
    m.contains("Location History")
        && (m.ends_with("/Records.json") || m.ends_with("/Location History.json"))
}
