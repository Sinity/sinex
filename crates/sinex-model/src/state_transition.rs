//! The interpretation shared by a state fold and its bounded input reader.
use crate::{Event, ReadingOrder, RecordLocation, Timestamp};
use serde_json::Value;

pub const SCOPE_FIELDS: &[&str] = &["scope", "bucket"];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SubjectField {
    /// A nonempty source string, optionally distinguished by a prefix.
    Text {
        field: &'static str,
        prefix: &'static str,
    },
    /// Strings stay literal; every other non-null JSON value is serialized.
    Scalar {
        field: &'static str,
        prefix: &'static str,
    },
}

impl SubjectField {
    pub fn field(self) -> &'static str {
        match self {
            Self::Text { field, .. } | Self::Scalar { field, .. } => field,
        }
    }
    fn read(self, payload: &Value) -> Option<String> {
        let value = payload.get(self.field())?;
        let (prefix, value) = match self {
            Self::Text { prefix, .. } => {
                (prefix, value.as_str().filter(|s| !s.is_empty())?.to_owned())
            }
            Self::Scalar { prefix, .. } => (
                prefix,
                match value {
                    Value::Null => return None,
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                },
            ),
        };
        Some(format!("{prefix}{value}"))
    }
}

pub fn subject(fields: &[SubjectField], payload: &Value) -> Option<String> {
    fields.iter().find_map(|field| field.read(payload))
}

/// The scope a record names: the first of its scope fields that holds a
/// string. An empty string is still a captured scope; other JSON types do
/// not invent one. A record that names none can be matched to no other.
pub fn scope(payload: &Value) -> Option<String> {
    scope_name(payload).map(str::to_owned)
}

fn scope_name(payload: &Value) -> Option<&str> {
    SCOPE_FIELDS
        .iter()
        .find_map(|field| payload.get(*field).and_then(Value::as_str))
}

/// At one instant the recorded sequence wins, then the record evidence.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Order {
    pub at: Timestamp,
    pub reading: ReadingOrder,
    pub record: RecordOrder,
}

impl Order {
    pub fn of(event: &Event) -> Option<Self> {
        Some(Self {
            at: event.ts_orig.at?,
            reading: event.reading_order,
            record: RecordOrder::of(
                &event.event_type,
                &event.source,
                &event.payload,
                event.location(),
                event.equivalence_key.as_ref().map(|key| key.0.as_str()),
                event.record_hash,
            )?,
        })
    }
}

/// Grouping keys can coincide for distinct live records, for example when a
/// keyless source reuses a native ID. Preserve the existing order of distinct
/// keys and resolve equal keys by the source fingerprint and record location.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct RecordOrder {
    key: String,
    evidence: Option<([u8; 32], RecordLocation, u64)>,
    // A field key and a keyless citation can have the same serialized key.
    keyed: bool,
}

impl RecordOrder {
    pub fn of(
        event_type: &str,
        source: &str,
        payload: &Value,
        location: Option<(RecordLocation, u64)>,
        equivalence_key: Option<&str>,
        record_hash: [u8; 32],
    ) -> Option<Self> {
        // Derived inputs must have a field key. Its live reading is unique
        // in the key's namespace, and its hash can include reading IDs.
        if location.is_none() && equivalence_key.is_none() {
            return None;
        }
        Some(Self {
            key: crate::record::stable_from_parts(
                event_type,
                source,
                payload,
                location,
                equivalence_key,
                None,
            )?,
            evidence: location.map(|(location, index)| (record_hash, location, index)),
            keyed: equivalence_key.is_some(),
        })
    }
}

/// A missing subject is not evidence of continuity.
pub fn refreshes(previous: Option<&str>, next: Option<&str>) -> bool {
    previous.is_some() && previous == next
}

/// An interruption addresses a captured scope or a value on the latest
/// observation in that scope. Earlier labels and later evidence do not route it.
pub enum Target<'a> {
    Scope(&'a str),
    Field(&'static str, &'a str),
}

impl<'a> Target<'a> {
    pub fn new(payload: &'a Value, per: Option<&'static str>) -> Option<Self> {
        match per {
            None | Some("scope") => scope_name(payload).map(Self::Scope),
            Some(field) => Some(Self::Field(field, payload.get(field)?.as_str()?)),
        }
    }

    pub fn matches(&self, name: &str, latest: &Value) -> bool {
        match *self {
            Self::Scope(scope) => name == scope,
            Self::Field(field, value) => latest.get(field).and_then(Value::as_str) == Some(value),
        }
    }
}

/// Project only the values needed by these keys and the existing record key.
pub fn payload_fields(subjects: &[SubjectField]) -> Vec<&'static str> {
    let mut fields = SCOPE_FIELDS.to_vec();
    fields.push(crate::record::NATIVE_ID);
    for subject in subjects {
        if !fields.contains(&subject.field()) {
            fields.push(subject.field());
        }
    }
    fields
}

#[cfg(test)]
mod tests;
