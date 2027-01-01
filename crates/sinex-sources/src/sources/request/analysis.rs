//! Authenticated analysis requests keep their own source material.
use serde_json::{Map, Value};
use sinex_model::{Class, event_types::analysis::AnalysisRequest, json::JsonExt};
use sinex_source_core::{RecordContext, RecordError, RecordResult, SourceSpec};

use super::Request;
use sinex_source_core::InputFormat;

pub const REQUEST: Request<AnalysisRequest> = Request {
    decode,
    spec: SourceSpec {
        name: "analysis.request",
        purpose: "authored analysis questions",
        parser: "analysis-request",
        parser_version: 3,
        event_types: &["analysis.request"],
        ..super::spec(Class::Open)
    },
};

fn decode(
    record: &Map<String, Value>,
    context: &RecordContext<'_>,
) -> Result<Vec<AnalysisRequest>, RecordError> {
    let mut request: AnalysisRequest =
        serde_json::from_value(Value::Object(record.clone())).record("invalid record")?;
    request.by = context
        .manifest
        .details
        .str("actor")
        .record("analysis request has no authenticated actor")?
        .into();
    Ok(vec![request])
}

impl super::Authored for AnalysisRequest {
    const PATH: &'static str = "analysis";
}

pub const FORMAT: InputFormat = crate::sources::declare(
    "analysis",
    || vec![&REQUEST.spec],
    |_| Ok(Box::new(REQUEST.source())),
);

#[cfg(test)]
mod tests;
