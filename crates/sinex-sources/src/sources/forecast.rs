//! Authenticated forecast requests stored as JSON-line materials.
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sinex_model::{
    Class, InputRef, Timestamp,
    event_types::forecast::{ForecastRecord, Issued, Resolved},
    json::JsonExt,
};
use sinex_source_core::{
    DeclaredSource, Expectation, Framer, Intake, RecordContext, RecordError, RecordResult,
    SourceSpec, Stateless, StatelessParser,
    discovery::DiscoverySpec,
    drivers::{
        Acquired,
        export_archive::{Framing, frame_lines},
    },
};

pub const REQUEST: SourceSpec = SourceSpec {
    name: "forecast.request",
    intake: Intake::Request,
    expect: Expectation::OnDemand,
    purpose: "submitted probability forecasts",
    parser: "forecast-request",
    event_types: &["forecast.issued", "forecast.resolved"],
    framer: Framer::export(frame_lines, Framing::Lines),
    ..SourceSpec::of_class(Class::Guarded)
};

#[derive(Serialize, Deserialize)]
#[serde(tag = "record", rename_all = "snake_case")]
enum Line {
    Issued(Issued),
    Resolved(Resolved),
}
pub struct RequestParser;
impl StatelessParser for RequestParser {
    type Record<'a> = Map<String, Value>;
    type Payload = ForecastRecord;
    fn parse(
        &self,
        record: &Map<String, Value>,
        context: &RecordContext<'_>,
    ) -> Result<Vec<ForecastRecord>, RecordError> {
        let actor = context
            .manifest
            .details
            .str("actor")
            .filter(|s| !s.trim().is_empty())
            .record("forecast manifest has no actor")?;
        let at = context
            .manifest
            .details
            .str("written_at_ns")
            .and_then(|s| s.parse::<i128>().ok())
            .and_then(|ns| Timestamp::from_unix_ns(ns).ok())
            .record("forecast manifest has no time")?;
        let mut object = record.clone();
        object.insert("by".into(), json!(actor));
        object.insert("at".into(), json!(at));
        let line: Line = serde_json::from_value(Value::Object(object)).record("invalid record")?;
        let payload = match line {
            Line::Issued(x) => {
                if !x.probability.is_finite()
                    || !(0.0..=1.0).contains(&x.probability)
                    || x.target.trim().is_empty()
                    || x.criteria.trim().is_empty()
                    || x.information_cutoff > x.at
                    || x.horizon <= x.at
                {
                    return Err(RecordError::new(
                        "invalid forecast probability, target, criteria or temporal bounds",
                    ));
                }
                ForecastRecord::Issued(x)
            }
            Line::Resolved(x) => {
                if x.evidence.is_empty() || x.outcome_at.is_some_and(|t| t > x.at) {
                    return Err(RecordError::new(
                        "resolution needs evidence and a nonfuture outcome time",
                    ));
                }
                ForecastRecord::Resolved(x)
            }
        };
        Ok(vec![payload])
    }
}
pub fn request_source() -> DeclaredSource<Stateless<RequestParser>> {
    DeclaredSource {
        spec: REQUEST,
        parser: Stateless(RequestParser),
    }
}

/// Both acts keep their bytes, with the author and time Sinex records.
pub fn request_material(
    record: ForecastRecord,
    actor: &str,
    host: &str,
    at: Timestamp,
) -> Acquired {
    let line = match record {
        ForecastRecord::Issued(x) => Line::Issued(x),
        ForecastRecord::Resolved(x) => Line::Resolved(x),
    };
    super::request::material(
        InputRef {
            kind: "forecast".into(),
            locator: "requests".into(),
            host: host.into(),
        },
        at,
        json!({
            "path": "forecast",
            "host": host,
            "actor": actor,
            "written_at_ns": at.unix_ns().to_string(),
            "read_at_ns": super::request::order(at),
            "media_type": "application/x-sinex-forecast-request",
        }),
        [line],
    )
}

input_format! { pub FORMAT = "forecast" {
    specs: [REQUEST], parser: |_b| Stateless(RequestParser),
    discovery: DiscoverySpec::DEFAULT,
    plan: none, reader: none,
} }

#[cfg(test)]
mod tests;
