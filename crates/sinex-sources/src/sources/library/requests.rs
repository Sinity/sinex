//! Library requests and their captured author and time.
use super::super::request::Request;
use super::SourceSpec;
use serde_json::{Map, Value, json};
use sinex_model::event_types::library::LibraryRecord;
use sinex_model::json::JsonExt;
use sinex_model::{Class, InputRef, ReadingOrder, Timestamp};
use sinex_source_core::drain::RecordContext;
use sinex_source_core::drivers::Acquired;
use sinex_source_core::{RecordError, RecordResult};

/// Payload bytes stay the registered library shape. A request's copy
/// facts also make its event cite the prepared rendition.
pub struct RequestPayload {
    record: LibraryRecord,
    citation: Option<sinex_model::OwnedBlob>,
}
impl sinex_model::Payloads for RequestPayload {
    fn build(
        &self,
        source: &str,
        origin: sinex_model::Origin,
        order: ReadingOrder,
        hash: [u8; 32],
        class: Class,
    ) -> Result<sinex_model::Event, sinex_model::BuildError> {
        let mut event = self.record.build(source, origin, order, hash, class)?;
        event.owned_blobs.extend(self.citation.clone());
        Ok(event)
    }
}

pub const REQUEST: Request<RequestPayload> = Request {
    decode,
    spec: SourceSpec {
        name: "library.request",
        purpose: "the media library",
        parser: "library-request",
        parser_version: 2,
        event_types: sinex_model::event_types::library::REQUEST_TYPES,
        ..super::super::request::spec(Class::Open)
    },
};

fn decode(
    record: &Map<String, Value>,
    context: &RecordContext<'_>,
) -> Result<Vec<RequestPayload>, RecordError> {
    let by = context
        .manifest
        .details
        .str("actor")
        .record("library request manifest has no actor")?
        .to_owned();
    let at = context
        .manifest
        .details
        .str("written_at_ns")
        .and_then(|s| s.parse::<i128>().ok())
        .and_then(|ns| Timestamp::from_unix_ns(ns).ok())
        .record("library request manifest has no time")?;
    let mut object = record.clone();
    match object.str("record") {
        Some("curation") => {
            let via = context
                .manifest
                .details
                .str("via")
                .record("library request manifest has no channel")?
                .to_owned();
            object.insert("author".into(), Value::String(by));
            object.insert("via".into(), Value::String(via));
            object.insert(
                "at".into(),
                serde_json::to_value(at).expect("time serializes"),
            );
        }
        Some("view") => {
            object.insert("by".into(), Value::String(by));
        }
        _ => {
            object.insert("by".into(), Value::String(by));
            object.insert(
                "at".into(),
                serde_json::to_value(at).expect("time serializes"),
            );
        }
    }
    let record: LibraryRecord =
        serde_json::from_value(Value::Object(object)).record("not a library record")?;
    let citation = match context.manifest.details.get("owned_blobs") {
        None => None,
        Some(facts) => {
            let facts: Vec<sinex_model::OwnedBlob> = serde_json::from_value(facts.clone())
                .record("invalid library request citation facts")?;
            let mut seen = std::collections::BTreeSet::new();
            if facts.is_empty()
                || facts.iter().any(|fact| {
                    !seen.insert(fact.blob.clone())
                        || i64::try_from(fact.size).is_err()
                        || fact
                            .blob
                            .strip_prefix("blake3:")
                            .is_none_or(|hash| blake3::Hash::from_hex(hash).is_err())
                })
            {
                return Err(RecordError::new(
                    "invalid or duplicate library request citation facts",
                ));
            }
            match &record {
                LibraryRecord::Rendition(rendition) => Some(
                    facts
                        .into_iter()
                        .find(|fact| fact.blob == rendition.content)
                        .record("rendition content differs from prepared citation")?,
                ),
                _ => None,
            }
        }
    };
    Ok(vec![RequestPayload { record, citation }])
}

/// Who writes a request, computed by the daemon from the caller.
#[derive(Clone, Copy, Debug)]
pub struct RequestWriter<'a> {
    pub author: &'a str,
    pub via: &'a str,
}

impl Request<RequestPayload> {
    /// A request as a material ready for `drivers::batches`: the request lines
    /// and their manifest, written at `at` (the time its records carry).
    pub fn material(
        &self,
        records: &[LibraryRecord],
        writer: RequestWriter<'_>,
        host: &str,
        action: &str,
        at: Timestamp,
    ) -> Acquired {
        let mut manifest =
            super::super::request::authored("library", self.spec.parser, writer.author, host, at);
        manifest["via"] = json!(writer.via);
        manifest["action"] = json!(action);
        super::super::request::material(
            InputRef {
                kind: "operator".into(),
                locator: "library".into(),
                host: host.to_owned(),
            },
            at,
            manifest,
            records,
        )
    }
}
