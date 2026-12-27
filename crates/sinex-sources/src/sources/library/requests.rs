//! Library requests and their captured author and time.
use super::REQUEST;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sinex_model::event_types::library::{Curation, LibraryRecord, Rendition, View};
use sinex_model::json::JsonExt;
use sinex_model::{Class, InputRef, ReadingOrder, Timestamp};
use sinex_source_core::drain::RecordContext;
use sinex_source_core::drivers::Acquired;
use sinex_source_core::registry::DeclaredSource;
use sinex_source_core::{RecordError, RecordResult, Stateless, StatelessParser};

/// One request line: a record tagged with its kind. Who wrote it, the
/// channel and the time in the line are ignored; the parser fills them from
/// the manifest.
#[derive(Deserialize, Serialize)]
#[serde(tag = "record", rename_all = "snake_case")]
enum Line {
    Rendition(Rendition),
    Curation(Curation),
    View(View),
}

impl From<LibraryRecord> for Line {
    fn from(record: LibraryRecord) -> Self {
        match record {
            LibraryRecord::Rendition(x) => Line::Rendition(x),
            LibraryRecord::Curation(x) => Line::Curation(x),
            LibraryRecord::View(x) => Line::View(x),
        }
    }
}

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

pub struct RequestParser;

impl StatelessParser for RequestParser {
    type Record<'a> = Map<String, Value>;
    type Payload = RequestPayload;

    fn parse(
        &self,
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
        let line: Line =
            serde_json::from_value(Value::Object(object)).record("not a library record")?;
        let record = match line {
            Line::Rendition(x) => LibraryRecord::Rendition(x),
            Line::Curation(x) => LibraryRecord::Curation(x),
            Line::View(x) => LibraryRecord::View(x),
        };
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
}

pub fn request_source() -> DeclaredSource<Stateless<RequestParser>> {
    DeclaredSource {
        spec: REQUEST,
        parser: Stateless(RequestParser),
    }
}

/// Who writes a request, computed by the daemon from the caller.
#[derive(Clone, Copy, Debug)]
pub struct RequestWriter<'a> {
    pub author: &'a str,
    pub via: &'a str,
}

/// A request as a material ready for `drivers::batches`: the request lines
/// and their manifest, written at `at` (the time its records carry).
pub fn request_material(
    records: &[LibraryRecord],
    writer: RequestWriter<'_>,
    host: &str,
    action: &str,
    at: Timestamp,
) -> Acquired {
    super::super::request::material(
        InputRef {
            kind: "operator".into(),
            locator: "library".into(),
            host: host.to_owned(),
        },
        at,
        json!({
            "path": "library",
            "host": host,
            "media_type": "application/x-sinex-library-request",
            "actor": writer.author,
            "via": writer.via,
            "action": action,
            "written_at_ns": at.unix_ns().to_string(),
            "read_at_ns": super::super::request::order(at),
        }),
        records.iter().cloned().map(Line::from),
    )
}
