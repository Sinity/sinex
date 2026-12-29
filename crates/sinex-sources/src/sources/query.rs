//! Authenticated moment marks and saved queries stored as JSON-line materials.
use serde_json::{Map, Value, json};
use sinex_model::{Class, InputRef, Timestamp, event_types::query::QueryRecord, json::JsonExt};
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
    name: "query.request",
    intake: Intake::Request,
    expect: Expectation::OnDemand,
    purpose: "moment marks and saved queries",
    parser: "query-request",
    parser_version: 3,
    event_types: &["operator.mark", "query.saved"],
    framer: Framer::export(frame_lines, Framing::Lines),
    ..SourceSpec::of_class(Class::Guarded)
};

pub struct RequestParser;
impl StatelessParser for RequestParser {
    type Record<'a> = Map<String, Value>;
    type Payload = QueryRecord;
    fn parse(
        &self,
        record: &Map<String, Value>,
        context: &RecordContext<'_>,
    ) -> Result<Vec<QueryRecord>, RecordError> {
        let actor = context
            .manifest
            .details
            .str("actor")
            .filter(|s| !s.trim().is_empty())
            .record("query manifest has no actor")?;
        let at = context
            .manifest
            .details
            .str("written_at_ns")
            .and_then(|s| s.parse::<i128>().ok())
            .and_then(|ns| Timestamp::from_unix_ns(ns).ok())
            .record("query manifest has no time")?;
        let host = context
            .manifest
            .detail("host")
            .as_str()
            .filter(|s| !s.is_empty())
            .record("query manifest has no host")?;
        let mut object = record.clone();
        object.insert("by".into(), json!(actor));
        object.insert("written_at".into(), json!(at));
        let mut payload: QueryRecord =
            serde_json::from_value(Value::Object(object)).record("invalid record")?;
        match &mut payload {
            QueryRecord::Mark(x) => x.host = host.into(),
            QueryRecord::Saved(x) => {
                // Authoring resolves other saved questions. Replay checks the
                // stored declarations independently of today's definitions.
                sinex_query::saved::validate_parameters(
                    &sinex_model::query_definition::SavedQuery {
                        name: x.name.clone(),
                        query: x.query.clone(),
                        template: x.template.clone(),
                        parameters: x.parameters.clone(),
                    },
                )
                .record("invalid record")?;
            }
        }
        Ok(vec![payload])
    }
}
pub fn request_source() -> DeclaredSource<Stateless<RequestParser>> {
    DeclaredSource {
        spec: REQUEST,
        parser: Stateless(RequestParser),
    }
}

/// Keep request bytes with the author and time Sinex records.
pub fn request_material(record: QueryRecord, actor: &str, host: &str, at: Timestamp) -> Acquired {
    super::request::material(
        InputRef {
            kind: "query".into(),
            locator: "requests".into(),
            host: host.into(),
        },
        at,
        json!({
            "path": "query",
            "host": host,
            "actor": actor,
            "written_at_ns": at.unix_ns().to_string(),
            "read_at_ns": super::request::order(at),
            "media_type": "application/x-sinex-query-request",
        }),
        [record],
    )
}

input_format! { pub FORMAT = "query" {
    specs: [REQUEST], parser: |_b| Stateless(RequestParser),
    discovery: DiscoverySpec::DEFAULT,
    plan: none, reader: none,
} }

#[cfg(test)]
mod tests;
