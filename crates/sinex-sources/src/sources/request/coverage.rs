//! Source reader outcomes stored as JSON-line materials.
use serde_json::{Map, Value, json};
use sinex_model::{
    Class, InputRef,
    event_types::coverage::{CoverageState, SourceCoverage},
};
use sinex_source_core::{RecordContext, RecordError, RecordResult, SourceSpec, drivers::Acquired};

use super::Request;
use sinex_source_core::InputFormat;

pub const REQUEST: Request<SourceCoverage> = Request {
    decode,
    spec: SourceSpec {
        name: "source.observation",
        purpose: "source read outcomes and coverage observations",
        parser: "source-observation",
        event_types: &["source.coverage"],
        ..super::spec(Class::Open)
    },
};

fn decode(
    record: &Map<String, Value>,
    context: &RecordContext<'_>,
) -> Result<Vec<SourceCoverage>, RecordError> {
    let observation: SourceCoverage =
        serde_json::from_value(Value::Object(record.clone())).record("invalid record")?;
    if observation.observed_source.is_empty()
        || observation.binding.is_empty()
        || observation.started_at > observation.ended_at
        || context.manifest.detail("host").as_str() != Some(observation.host.as_str())
        || (observation.state == CoverageState::Missing && observation.reason.is_none())
        || (observation.state == CoverageState::Observed && observation.failures != 0)
    {
        return Err(RecordError::new("invalid source coverage observation"));
    }
    Ok(vec![observation])
}

impl Request<SourceCoverage> {
    pub fn material(&self, observation: SourceCoverage) -> Acquired {
        let at = observation.ended_at;
        super::material(
            InputRef {
                kind: "source-observation".into(),
                locator: observation.binding.clone(),
                host: observation.host.clone(),
            },
            at,
            json!({
                "path": "source-observation",
                "host": observation.host,
                "read_at_ns": super::order(at),
                "media_type": "application/x-sinex-source-observation",
            }),
            [observation],
        )
    }
}

pub const FORMAT: InputFormat = crate::sources::declare(
    "source-observation",
    || vec![&REQUEST.spec],
    |_| Ok(Box::new(REQUEST.source())),
);

#[cfg(test)]
mod tests;
