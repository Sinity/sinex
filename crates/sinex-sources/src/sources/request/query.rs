//! Authenticated moment marks and saved queries stored as JSON-line materials.
use serde_json::{Map, Value};
use sinex_model::{Class, event_types::query::QueryRecord};
use sinex_source_core::{RecordContext, RecordError, RecordResult, SourceSpec};

use super::Request;
use sinex_source_core::InputFormat;

pub const REQUEST: Request<QueryRecord> = Request {
    decode,
    spec: SourceSpec {
        name: "query.request",
        purpose: "moment marks and saved queries",
        parser: "query-request",
        parser_version: 3,
        event_types: &["operator.mark", "query.saved"],
        ..super::spec(Class::Guarded)
    },
};

fn decode(
    record: &Map<String, Value>,
    context: &RecordContext<'_>,
) -> Result<Vec<QueryRecord>, RecordError> {
    let object = super::stamped::<QueryRecord>(record, context, "written_at")?;
    let host = context
        .manifest
        .detail("host")
        .as_str()
        .filter(|s| !s.is_empty())
        .record("query manifest has no host")?;
    let mut payload: QueryRecord =
        serde_json::from_value(Value::Object(object)).record("invalid record")?;
    match &mut payload {
        QueryRecord::Mark(x) => x.host = host.into(),
        QueryRecord::Saved(x) => {
            // Authoring resolves other saved questions. Replay checks the
            // stored declarations independently of today's definitions.
            sinex_query::saved::validate_parameters(&sinex_model::query_definition::SavedQuery {
                name: x.name.clone(),
                query: x.query.clone(),
                template: x.template.clone(),
                parameters: x.parameters.clone(),
            })
            .record("invalid record")?;
        }
    }
    Ok(vec![payload])
}

impl super::Authored for QueryRecord {
    const PATH: &'static str = "query";
}

pub const FORMAT: InputFormat = crate::sources::declare(
    "query",
    || vec![&REQUEST.spec],
    |_| Ok(Box::new(REQUEST.source())),
);

#[cfg(test)]
mod tests;
