//! Authenticated analysis requests keep their own source material.
use serde_json::{Map, Value, json};
use sinex_model::{
    Class, InputRef, Timestamp, event_types::analysis::AnalysisRequest, json::JsonExt,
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
    name: "analysis.request",
    intake: Intake::Request,
    expect: Expectation::OnDemand,
    purpose: "authored analysis questions",
    parser: "analysis-request",
    parser_version: 3,
    event_types: &["analysis.request"],
    framer: Framer::export(frame_lines, Framing::Lines),
    ..SourceSpec::of_class(Class::Open)
};
pub struct RequestParser;
impl StatelessParser for RequestParser {
    type Record<'a> = Map<String, Value>;
    type Payload = AnalysisRequest;
    fn parse(
        &self,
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
}
pub fn request_source() -> DeclaredSource<Stateless<RequestParser>> {
    DeclaredSource {
        spec: REQUEST,
        parser: Stateless(RequestParser),
    }
}
pub fn request_material(
    record: AnalysisRequest,
    actor: &str,
    host: &str,
    at: Timestamp,
) -> Acquired {
    super::request::material(
        InputRef {
            kind: "analysis".into(),
            locator: "requests".into(),
            host: host.into(),
        },
        at,
        json!({
            "path": "analysis",
            "host": host,
            "actor": actor,
            "written_at_ns": at.unix_ns().to_string(),
            "read_at_ns": super::request::order(at),
            "media_type": "application/x-sinex-analysis-request",
        }),
        [record],
    )
}

input_format! { pub FORMAT = "analysis" {
    specs: [REQUEST], parser: |_b| Stateless(RequestParser),
    discovery: DiscoverySpec::DEFAULT,
    plan: none, reader: none,
} }

#[cfg(test)]
mod tests;
