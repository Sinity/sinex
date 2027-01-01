//! Authenticated forecast requests stored as JSON-line materials.
use serde_json::{Map, Value};
use sinex_model::{Class, event_types::forecast::ForecastRecord};
use sinex_source_core::{RecordContext, RecordError, RecordResult, SourceSpec};

use super::Request;
use sinex_source_core::InputFormat;

pub const REQUEST: Request<ForecastRecord> = Request {
    decode,
    spec: SourceSpec {
        name: "forecast.request",
        purpose: "submitted probability forecasts",
        parser: "forecast-request",
        event_types: &["forecast.issued", "forecast.resolved"],
        ..super::spec(Class::Guarded)
    },
};

fn decode(
    record: &Map<String, Value>,
    context: &RecordContext<'_>,
) -> Result<Vec<ForecastRecord>, RecordError> {
    let object = super::stamped::<ForecastRecord>(record, context, "at")?;
    let payload: ForecastRecord =
        serde_json::from_value(Value::Object(object)).record("invalid record")?;
    match &payload {
        ForecastRecord::Issued(x) => {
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
        }
        ForecastRecord::Resolved(x) => {
            if x.evidence.is_empty() || x.outcome_at.is_some_and(|t| t > x.at) {
                return Err(RecordError::new(
                    "resolution needs evidence and a nonfuture outcome time",
                ));
            }
        }
    }
    Ok(vec![payload])
}

impl super::Authored for ForecastRecord {
    const PATH: &'static str = "forecast";
}

pub const FORMAT: InputFormat = crate::sources::declare(
    "forecast",
    || vec![&REQUEST.spec],
    |_| Ok(Box::new(REQUEST.source())),
);

#[cfg(test)]
mod tests;
