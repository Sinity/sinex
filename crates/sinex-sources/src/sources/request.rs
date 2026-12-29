//! The material of a request Sinex writes itself: one JSON line per record,
//! read once, in the order of the time it was written.
use serde::Serialize;
use serde_json::Value;
use sinex_model::{
    InputRef, Manifest, MaterialId, ObservationFacts, ReadingOrder, RevisionChange, Timestamp,
};
use sinex_source_core::drivers::{Acquired, NewMaterial};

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
