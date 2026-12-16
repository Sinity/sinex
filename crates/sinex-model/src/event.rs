//! Events: one reading of a record in a material, or one result derived from
//! parent events. Built here from a typed payload; stored only by admission.
use crate::{Class, EquivalenceKey, EventId, EventPayload, MaterialId, ReplaceRule, TsOrig};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Where in a material the record an event came from starts. Stable when the
/// material is read again, so it is the identity of a keyless record.
#[derive(
    schemars::JsonSchema,
    Clone,
    Copy,
    Debug,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
)]
pub struct RecordLocation {
    pub material: MaterialId,
    /// Byte offset of the record's first byte within the material.
    pub record_offset: u64,
}

/// Which of two readings of one record is newer. Each source defines it so it
/// only grows: a file offset, a poll time, an export date. Only a newer reading
/// replaces a live one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ReadingOrder(pub i64);

/// Whether a reading says the record exists or was removed at the source.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize, crate::DbCheck,
)]
#[serde(rename_all = "snake_case")]
pub enum RecordState {
    #[default]
    Present,
    /// The source deleted it; this is a fact, recorded as a newer reading.
    Removed,
}

/// Where an event came from: exactly one of a record location or parent events.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Origin {
    Record {
        location: RecordLocation,
        /// Output number when one record yields several events.
        output_index: u64,
    },
    Derived {
        parents: Vec<EventId>,
    },
}

#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
pub enum BuildError {
    #[error("payload of {0} did not serialize to a JSON object")]
    NotAnObject(String),
    #[error("unstorable_character: NUL in payload at {pointer:?}")]
    UnstorableCharacter { pointer: String },
    #[error("a derived event needs at least one parent")]
    NoParents,
    #[error("a location-keyed type ({0}) cannot be derived; derived events need key fields")]
    DerivedWithoutKey(String),
    #[error("{0}")]
    Declaration(String),
    #[error("payload is not a valid {0}: {1}")]
    Payload(String, String),
    #[error("stored derivation key does not decode: {0}")]
    Key(String),
}

impl BuildError {
    /// A stored diagnostic names the problem, never a rejected field value.
    pub fn failure_reason(&self) -> String {
        match self {
            Self::UnstorableCharacter { .. }
            | Self::NoParents
            | Self::NotAnObject(_)
            | Self::DerivedWithoutKey(_) => self.to_string(),
            Self::Payload(kind, _) => format!("invalid_payload: {kind}"),
            Self::Declaration(_) => "invalid_declaration".into(),
            Self::Key(_) => "invalid_derivation_key".into(),
        }
    }
}

/// An event ready for admission.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Event {
    pub id: EventId,
    pub event_type: String,
    pub kind_version: u64,
    pub validation: crate::Validation,
    pub source: String,
    pub origin: Origin,
    pub ts_orig: TsOrig,
    pub payload: Value,
    /// Set when this record has field identity; `None` uses its location.
    pub equivalence_key: Option<EquivalenceKey>,
    pub replace: Option<ReplaceRule>,
    pub reading_order: ReadingOrder,
    /// BLAKE3 of the record as read, without declared volatile fields. Two
    /// readings with the same hash are a repeat.
    pub record_hash: [u8; 32],
    pub record_state: RecordState,
    pub class: Class,
    /// Stored bytes the payload owns beyond the material (a tombstone of the
    /// event removes them). Set at build; not read back from the store.
    pub owned_blobs: Vec<crate::OwnedBlob>,
}

impl Event {
    /// Build an event from a typed payload: its key, time, record state and
    /// owned blobs are the kind's registered declaration evaluated on the
    /// serialized payload. The ID is assigned here and never derived from
    /// content.
    pub fn build<P: EventPayload>(
        payload: &P,
        source: &str,
        origin: Origin,
        reading_order: ReadingOrder,
        record_hash: [u8; 32],
        class: Class,
    ) -> Result<Self, BuildError> {
        let value = serde_json::to_value(payload)
            .map_err(|e| BuildError::Payload(P::EVENT_TYPE.into(), e.to_string()))?;
        if !value.is_object() {
            return Err(BuildError::NotAnObject(P::EVENT_TYPE.into()));
        }
        let crate::kinds::Evaluated {
            equivalence_key,
            ts_orig,
            record_state,
            owned_blobs,
            class,
        } = P::declaration().evaluate(&value, class)?;
        if let Origin::Derived { parents } = &origin {
            if parents.is_empty() {
                return Err(BuildError::NoParents);
            }
            if equivalence_key.is_none() {
                return Err(BuildError::DerivedWithoutKey(P::EVENT_TYPE.into()));
            }
        }
        Ok(Self {
            id: EventId::new(),
            event_type: P::EVENT_TYPE.into(),
            kind_version: P::VERSION,
            validation: crate::Validation::Validated,
            source: source.to_owned(),
            origin,
            ts_orig,
            payload: value,
            equivalence_key,
            replace: Some(P::REPLACE),
            reading_order,
            record_hash,
            record_state,
            class,
            owned_blobs,
        })
    }

    /// Reject strings PostgreSQL cannot store, naming only their field path.
    /// Declared JSON derivations use the same boundary as typed builders.
    pub fn check_payload(value: &Value) -> Result<(), BuildError> {
        match unstorable_character(value) {
            Some(pointer) => Err(BuildError::UnstorableCharacter { pointer }),
            None => Ok(()),
        }
    }

    /// An outside reading awaiting the writer's declaration checks.
    pub fn submitted(
        kind: crate::KindRef,
        payload: Value,
        source: String,
        origin: Origin,
        reading_order: ReadingOrder,
        record_hash: [u8; 32],
        class: Class,
    ) -> Self {
        Self {
            id: EventId::new(),
            event_type: kind.name,
            kind_version: kind.version,
            validation: crate::Validation::Unvalidated,
            source,
            origin,
            ts_orig: TsOrig::unknown(),
            payload,
            equivalence_key: None,
            replace: None,
            reading_order,
            record_hash,
            record_state: RecordState::Present,
            class,
            owned_blobs: Vec::new(),
        }
    }

    pub fn kind_ref(&self) -> crate::KindRef {
        crate::KindRef {
            name: self.event_type.clone(),
            version: self.kind_version,
        }
    }

    pub fn location(&self) -> Option<(RecordLocation, u64)> {
        match self.origin {
            Origin::Record {
                location,
                output_index,
            } => Some((location, output_index)),
            Origin::Derived { .. } => None,
        }
    }

    /// Decode the payload back into its type.
    pub fn payload_as<P: EventPayload>(&self) -> Option<P> {
        (self.event_type == P::EVENT_TYPE)
            .then(|| serde_json::from_value(self.payload.clone()).ok())
            .flatten()
    }
}

/// Validate strings before any native parser or derivation stages its event.
/// Valid payloads allocate no diagnostic paths. Only the field pointer is
/// diagnosed, never the field's value. Debug quoting
/// in BuildError also makes a NUL in an object key safe to record as a reason.
fn unstorable_character(value: &Value) -> Option<String> {
    match value {
        Value::String(text) if text.contains('\0') => Some(String::new()),
        Value::Array(items) => items.iter().enumerate().find_map(|(index, item)| {
            unstorable_character(item).map(|path| format!("/{index}{path}"))
        }),
        Value::Object(fields) => fields.iter().find_map(|(key, item)| {
            let path = if key.contains('\0') {
                Some(String::new())
            } else {
                unstorable_character(item)
            }?;
            Some(format!(
                "/{}{path}",
                key.replace('~', "~0").replace('/', "~1")
            ))
        }),
        _ => None,
    }
}
