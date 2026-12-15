//! Stable record citations shared by derivations and their input readers.
use crate::{Event, EventId, RecordLocation};
use serde_json::Value;

pub const NATIVE_ID: &str = "native_id";

/// A stable name for the record an event was read from: `<type>:<native id>`
/// when the payload carries the source's own ID; for other captured events,
/// `<source>:<type>:<equivalence key>` when the record has a key, so a re-read
/// into a new material keeps it, and its record location otherwise;
/// `<type>:<equivalence key>` for a derived event, whose ID changes with
/// every recompute. It survives a replay, unlike the event ID.
pub fn identity(event: &Event) -> String {
    citation(
        &event.event_type,
        &event.source,
        &event.payload,
        event.location(),
        event.equivalence_key.as_ref().map(|key| key.0.as_str()),
        Some(event.id),
    )
    .expect("every event has a reading ID")
}

/// The record's admission identity within its source and kind: its
/// equivalence key when it has one, else its location, else its citation.
/// Unlike [`identity`], a native ID does not stand for a whole key that
/// holds more than that ID (rows of different tables sharing an ID).
pub fn admission_identity(event: &Event) -> String {
    match (&event.equivalence_key, event.location()) {
        (Some(key), _) => format!("key:{}", key.0),
        (None, Some((location, output_index))) => {
            format!("at:{}", coordinates(location, output_index))
        }
        (None, None) => identity(event),
    }
}

fn citation(
    event_type: &str,
    source: &str,
    payload: &Value,
    location: Option<(RecordLocation, u64)>,
    equivalence_key: Option<&str>,
    fallback: Option<EventId>,
) -> Option<String> {
    if let Some(native) = payload.get(NATIVE_ID).and_then(Value::as_str) {
        return Some(format!("{event_type}:{native}"));
    }
    Some(match (location, equivalence_key) {
        (Some(_), Some(key)) => format!("{source}:{event_type}:{key}"),
        (Some((location, output_index)), None) => coordinates(location, output_index),
        (None, Some(key)) => format!("{event_type}:{key}"),
        (None, None) => fallback?.to_string(),
    })
}

/// The captured record key used for grouping observations and stable ties.
pub fn stable(event: &Event) -> String {
    stable_from_parts(
        &event.event_type,
        &event.source,
        &event.payload,
        event.location(),
        event.equivalence_key.as_ref().map(|key| key.0.as_str()),
        Some(event.id),
    )
    .expect("every event has a reading ID")
}

fn coordinates(location: RecordLocation, output_index: u64) -> String {
    format!(
        "{}:{}:{output_index}",
        location.material, location.record_offset
    )
}

/// The admission namespace is part of a field key's identity.
pub fn scoped_key(source: &str, event_type: &str, key: &str) -> String {
    serde_json::to_string(&(source, event_type, key)).expect("record identity serializes")
}

pub(crate) fn stable_from_parts(
    event_type: &str,
    source: &str,
    payload: &Value,
    location: Option<(RecordLocation, u64)>,
    equivalence_key: Option<&str>,
    fallback: Option<EventId>,
) -> Option<String> {
    if let Some(key) = equivalence_key {
        return Some(scoped_key(source, event_type, key));
    }
    let key = citation(event_type, source, payload, location, None, fallback)?;
    Some(scoped_key(source, event_type, &key))
}

#[cfg(test)]
mod tests;
