//! The material of a request Sinex writes itself: one JSON line per record,
//! read once, in the order of the time it was written.
use serde::Serialize;
use serde_json::{Map, Value, json};
use sinex_model::{
    InputRef, Manifest, MaterialId, ObservationFacts, ReadingOrder, RevisionChange, Timestamp,
};
use sinex_source_core::drivers::{Acquired, NewMaterial};
use sinex_source_core::{
    DeclaredSource, RecordContext, RecordError, SourceSpec, Stateless, StatelessParser,
};

type Decode<P> = fn(&Map<String, Value>, &RecordContext<'_>) -> Result<Vec<P>, RecordError>;

pub(super) const fn spec(class: sinex_model::Class) -> SourceSpec {
    SourceSpec {
        intake: sinex_source_core::Intake::Request,
        framer: sinex_source_core::Framer::export(
            sinex_source_core::drivers::export_archive::Framing::Lines,
        ),
        ..SourceSpec::of_class(class)
    }
}

/// A stored request has one source declaration and one decoder. Admission
/// and replay use the same decoder, including each payload's validation.
pub struct Request<P> {
    pub spec: SourceSpec,
    pub(super) decode: Decode<P>,
}

impl<P: sinex_model::Payloads> StatelessParser for Request<P> {
    type Record<'a> = Map<String, Value>;
    type Payload = P;

    fn parse(
        &self,
        record: &Map<String, Value>,
        context: &RecordContext<'_>,
    ) -> Result<Vec<P>, RecordError> {
        (self.decode)(record, context)
    }
}

impl<P: sinex_model::Payloads> Request<P> {
    pub fn source(self) -> DeclaredSource<Stateless<Self>> {
        DeclaredSource {
            spec: self.spec.clone(),
            parser: Stateless(self),
        }
    }
}

/// Authored requests with one typed record per command. The source's
/// parser name is also its media subtype. Preserve the exact supplied
/// bytes, even for fields the authenticated manifest overrides on read.
#[cfg(feature = "full")]
pub trait Authored: Serialize {
    const PATH: &'static str;
}

#[cfg(feature = "full")]
fn stamped<P: Authored>(
    record: &Map<String, Value>,
    context: &RecordContext<'_>,
    time_field: &str,
) -> Result<Map<String, Value>, RecordError> {
    use sinex_source_core::RecordResult;
    let actor = context
        .manifest
        .detail("actor")
        .as_str()
        .filter(|s| !s.trim().is_empty())
        .record_with(|| format!("{} manifest has no actor", P::PATH))?;
    let at = context
        .manifest
        .detail("written_at_ns")
        .as_str()
        .and_then(|s| s.parse::<i128>().ok())
        .and_then(|ns| Timestamp::from_unix_ns(ns).ok())
        .record_with(|| format!("{} manifest has no time", P::PATH))?;
    let mut object = record.clone();
    object.insert("by".into(), json!(actor));
    object.insert(time_field.into(), json!(at));
    Ok(object)
}

#[cfg(feature = "full")]
impl<P: Authored> Request<P> {
    pub fn material(&self, record: P, actor: &str, host: &str, at: Timestamp) -> Acquired {
        material(
            InputRef {
                kind: P::PATH.into(),
                locator: "requests".into(),
                host: host.into(),
            },
            at,
            authored(P::PATH, self.spec.parser, actor, host, at),
            [record],
        )
    }
}

pub(super) fn authored(path: &str, parser: &str, actor: &str, host: &str, at: Timestamp) -> Value {
    json!({
        "path": path, "host": host, "actor": actor,
        "written_at_ns": at.unix_ns().to_string(),
        "read_at_ns": order(at),
        "media_type": format!("application/x-sinex-{parser}"),
    })
}

/// The reading order of records written at `at`, which manifests also keep as
/// `read_at_ns`.
pub(super) fn order(at: Timestamp) -> i64 {
    i64::try_from(at.unix_ns()).unwrap_or(i64::MAX)
}

/// `lines` as a material ready for `drivers::batches`. The caller chooses
/// which facts its `manifest` holds: who wrote it, through which channel,
/// when and as what media type.
pub(super) fn material<T: Serialize>(
    input: InputRef,
    at: Timestamp,
    manifest: Value,
    lines: impl IntoIterator<Item = T>,
) -> Acquired {
    let mut bytes = Vec::new();
    let mut records = Vec::new();
    for line in lines {
        let start = bytes.len();
        serde_json::to_writer(&mut bytes, &line).expect("request records serialize");
        bytes.push(b'\n');
        records.push((start, bytes.len()));
    }
    let order = order(at);
    Acquired {
        memory: None,
        input,
        observation: ObservationFacts {
            observed_at: Some(at),
            changed: true,
            ..Default::default()
        },
        revision: RevisionChange::Appended,
        material: Some(NewMaterial {
            id: MaterialId::new(),
            bytes,
            stored: None,
            records,
            part_index: 0,
            previous_part: None,
            manifest: Manifest::from_json(manifest),
            reading_order: std::sync::Arc::new(move |_| ReadingOrder(order)),
            cursor_at: std::sync::Arc::new(|_| Ok(Value::Null)),
            aligned: false,
            removed: Vec::new(),
            owned_files: Vec::new(),
        }),
        cursor_without_material: Value::Null,
    }
}

#[cfg(test)]
mod tests;

#[cfg(feature = "full")]
pub mod analysis;
#[cfg(feature = "full")]
pub mod coverage;
pub mod duplicate_decision;
#[cfg(feature = "full")]
pub mod forecast;
#[cfg(feature = "full")]
pub mod query;
#[cfg(feature = "full")]
pub mod signals;
