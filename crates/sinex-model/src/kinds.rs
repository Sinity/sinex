//! Immutable declarations and their rules. Evaluation uses normalized payloads
//! and has no database, clock or source dependencies.
use crate::{
    Class, EquivalenceKey, OwnedBlob, RecordState, ReplaceRule, TimeQuality, Timestamp, TsOrig,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KindRef {
    pub name: String,
    pub version: u64,
}

impl KindRef {
    pub fn database_version(&self) -> Result<i64, String> {
        i64::try_from(self.version)
            .ok()
            .filter(|v| *v > 0)
            .ok_or_else(|| "kind version must be a positive bigint".into())
    }
}

#[derive(
    schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, crate::DbCheck,
)]
#[serde(rename_all = "snake_case")]
pub enum Validation {
    Validated,
    Unvalidated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, crate::DbCheck)]
#[serde(rename_all = "snake_case")]
pub enum Normalization {
    Rust,
    Json,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "rule", rename_all = "snake_case")]
pub enum KeyRule {
    Location,
    Fields {
        fields: Vec<String>,
    },
    WhenPresent {
        field: String,
        fields: Vec<String>,
    },
    WhenEqual {
        field: String,
        value: Value,
        then: Box<KeyRule>,
        otherwise: Box<KeyRule>,
    },
    /// Select fields only when identity text is supplied. Empty provider IDs
    /// never identify two otherwise unrelated records.
    WhenNonempty {
        field: String,
        trim: bool,
        then: Box<KeyRule>,
        otherwise: Box<KeyRule>,
    },
}

impl KeyRule {
    /// The equivalence key of `payload` under this rule, or none when the
    /// record is identified by its location: the rule selects no fields or
    /// a selected field is absent.
    pub fn key(&self, event_type: &str, payload: &Value) -> Option<EquivalenceKey> {
        let fields: Vec<&str> = self.fields(payload)?.iter().map(String::as_str).collect();
        EquivalenceKey::of(event_type, &fields, payload)
    }

    fn fields<'a>(&'a self, payload: &Value) -> Option<&'a Vec<String>> {
        match self {
            Self::Location => None,
            Self::Fields { fields } => Some(fields),
            Self::WhenPresent { field, fields } => payload
                .get(field)
                .filter(|value| !value.is_null())
                .map(|_| fields),
            Self::WhenEqual {
                field,
                value,
                then,
                otherwise,
            } => {
                if payload.get(field) == Some(value) {
                    then.fields(payload)
                } else {
                    otherwise.fields(payload)
                }
            }
            Self::WhenNonempty {
                field,
                trim,
                then,
                otherwise,
            } => {
                if payload
                    .get(field)
                    .and_then(Value::as_str)
                    .is_some_and(|value| !if *trim { value.trim() } else { value }.is_empty())
                {
                    then.fields(payload)
                } else {
                    otherwise.fields(payload)
                }
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "rule", rename_all = "snake_case")]
pub enum TimeRule {
    Unknown,
    /// A source supplies quality and precision beside the timestamp. Only an
    /// explicitly instantaneous value establishes an action's clock.
    InstantEvidence {
        field: String,
        evidence_field: String,
    },
    /// An instantaneous parent boundary keeps its own recorded time quality.
    Inherited {
        field: String,
        evidence_field: String,
    },
    FirstPresent {
        fields: Vec<String>,
        quality: TimeQuality,
    },
}

/// The serialized evidence beside a timestamp determines how to read its quality.
pub trait TimeEvidence {
    fn rule(field: String, evidence_field: String) -> TimeRule;
}

impl TimeEvidence for crate::event_types::work::WorkTimeQuality {
    fn rule(field: String, evidence_field: String) -> TimeRule {
        TimeRule::InstantEvidence {
            field,
            evidence_field,
        }
    }
}

impl TimeEvidence for Option<crate::event_types::derived::IntervalTimeEvidence> {
    fn rule(field: String, evidence_field: String) -> TimeRule {
        TimeRule::Inherited {
            field,
            evidence_field,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "rule", rename_all = "snake_case")]
pub enum RemovedRule {
    Never,
    /// Removed when the field holds the removal's time.
    WhenPresent {
        field: String,
    },
    /// Removed when the boolean field is true: the source marks the removal
    /// and may give no time for it.
    WhenTrue {
        field: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnedBlobRule {
    pub field: String,
    pub size: String,
    pub when: Option<String>,
}

/// The search read model requested by a declaration.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, crate::DbCheck)]
#[serde(rename_all = "snake_case")]
pub enum Search {
    None,
    Words,
    WordsAndTrigram,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SearchFields {
    pub mode: Search,
    pub fields: &'static [&'static str],
}

/// The one top-level field of a payload withheld from its reader
/// (`core.visible_events` shows `{"withheld": class}`). No stored payload
/// carries it, so readers can tell a withheld reading by its presence.
pub const WITHHELD: &str = "withheld";

/// A payload field's default class. Operator rules can raise or lower it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FieldHint {
    pub field: String,
    pub class: Class,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KindDeclaration {
    /// Outside declarations carry their role. Bundled definitions keep their
    /// immutable hashes and take the role from the payload catalog.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recall_class: Option<crate::event_types::RecallClass>,
    pub kind: KindRef,
    pub declaring_producer: String,
    pub payload_schema: Option<Value>,
    pub normalization: Normalization,
    pub key_rule: Option<KeyRule>,
    pub replace_rule: Option<ReplaceRule>,
    pub time_rule: Option<TimeRule>,
    pub field_hints: Vec<FieldHint>,
    pub removed_rule: Option<RemovedRule>,
    pub keep_known: Vec<String>,
    pub owned_blobs: Vec<OwnedBlobRule>,
    pub search: Search,
}

/// A JSON pointer into an annotation (for example `#/examples/0`) can
/// turn documentation into an active validation rule. Keep the whole
/// document in that case, and for references we cannot resolve locally.
fn references_resolve(value: &Value, stripped: &Value) -> bool {
    match value {
        Value::Object(object) => object.iter().all(|(key, value)| {
            if matches!(key.as_str(), "$ref" | "$dynamicRef" | "$recursiveRef") {
                value
                    .as_str()
                    .and_then(|s| s.strip_prefix('#'))
                    .is_some_and(|pointer| {
                        !pointer.contains('%') && stripped.pointer(pointer).is_some()
                    })
            } else {
                references_resolve(value, stripped)
            }
        }),
        Value::Array(values) => values.iter().all(|v| references_resolve(v, stripped)),
        _ => true,
    }
}

/// Visit only schema positions. Property names, literal objects in enum
/// and const, and extension data can themselves contain annotation names.
fn strip_schema_prose(schema: &mut Value) {
    let Some(object) = schema.as_object_mut() else {
        return;
    };
    for key in ["description", "title", "examples"] {
        object.remove(key);
    }
    for (keyword, value) in object {
        match keyword.as_str() {
            "properties" | "patternProperties" | "dependentSchemas" | "dependencies"
            | "definitions" | "$defs" => {
                if let Some(fields) = value.as_object_mut() {
                    fields.values_mut().for_each(strip_schema_prose);
                }
            }
            "allOf" | "anyOf" | "oneOf" | "prefixItems" | "items" if value.is_array() => {
                for item in value.as_array_mut().expect("array") {
                    strip_schema_prose(item);
                }
            }
            "not"
            | "if"
            | "then"
            | "else"
            | "items"
            | "additionalItems"
            | "contains"
            | "additionalProperties"
            | "propertyNames"
            | "unevaluatedItems"
            | "unevaluatedProperties"
            | "contentSchema" => strip_schema_prose(value),
            _ => {}
        }
    }
}

/// An immutable declaration paired with its computed identity. Only an
/// exact match of the entire body can reuse a bundled hash.
#[derive(Debug)]
pub struct Definition(KindDeclaration, String);

impl Definition {
    pub fn new(body: KindDeclaration) -> Self {
        let hash = match crate::event_types::definitions().get(&body.kind) {
            Some((compiled, hash)) if *compiled == &body => hash.clone(),
            _ => body.definition_hash(),
        };
        Self(body, hash)
    }

    pub fn body(&self) -> &KindDeclaration {
        &self.0
    }
    /// Display current bundled documentation only for a verified match.
    /// The original registered body remains available for provenance.
    pub fn documented_body(&self) -> &KindDeclaration {
        match crate::event_types::definitions().get(&self.0.kind) {
            Some((compiled, hash)) if *hash == self.1 => compiled,
            _ => self.body(),
        }
    }

    pub fn hash(&self) -> &str {
        &self.1
    }
    pub fn into_body(self) -> KindDeclaration {
        self.0
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Evaluated {
    pub equivalence_key: Option<EquivalenceKey>,
    pub ts_orig: TsOrig,
    pub record_state: RecordState,
    pub owned_blobs: Vec<OwnedBlob>,
    pub class: Class,
}

impl KindDeclaration {
    pub fn declared_recall_class(&self) -> Option<crate::event_types::RecallClass> {
        crate::event_types::find(&self.kind.name)
            .map(|k| k.recall_class)
            .or(self.recall_class)
    }

    pub fn historical(name: String) -> Self {
        Self {
            recall_class: None,
            kind: KindRef { name, version: 1 },
            declaring_producer: "sinex".into(),
            payload_schema: None,
            normalization: Normalization::Json,
            key_rule: None,
            replace_rule: None,
            time_rule: None,
            field_hints: vec![],
            removed_rule: None,
            keep_known: vec![],
            owned_blobs: vec![],
            search: Search::None,
        }
    }

    pub fn schemaless(
        kind: KindRef,
        producer: String,
        recall_class: Option<crate::event_types::RecallClass>,
    ) -> Self {
        Self {
            recall_class,
            kind,
            declaring_producer: producer,
            payload_schema: None,
            normalization: Normalization::Json,
            key_rule: Some(KeyRule::Location),
            replace_rule: Some(ReplaceRule::SuppressRepeat),
            time_rule: Some(TimeRule::Unknown),
            field_hints: vec![],
            removed_rule: Some(RemovedRule::Never),
            keep_known: vec![],
            owned_blobs: vec![],
            search: Search::None,
        }
    }

    /// The contract that controls validation, storage and interpretation.
    /// Readers still receive the full annotated schema.
    pub fn definition_hash(&self) -> String {
        if self.payload_schema.is_none() {
            return self.document_hash();
        }
        let mut contract = self.clone();
        contract.strip_prose(self);
        contract.document_hash()
    }

    pub(crate) fn strip_prose(&mut self, original: &Self) {
        if let Some(schema) = &mut self.payload_schema {
            strip_schema_prose(schema);
            if !references_resolve(schema, schema) {
                self.payload_schema.clone_from(&original.payload_schema);
            }
        }
    }

    pub fn same_contract(&self, other: &Self) -> bool {
        self == other || self.definition_hash() == other.definition_hash()
    }

    /// Old producers identify the exact stored document. Neither hash
    /// authorizes a kind outside the installed source or producer grant.
    pub fn accepts_hash(&self, hash: &str) -> bool {
        self.definition_hash() == hash || self.document_hash() == hash
    }

    /// The exact declaration attested by producers before schema 95.
    pub fn document_hash(&self) -> String {
        let canonical = canonical_json::canonical_json(self).expect("declarations serialize");
        blake3::hash(&canonical).to_hex().to_string()
    }

    pub fn evaluate(&self, payload: &Value, class: Class) -> Result<Evaluated, crate::BuildError> {
        if !payload.is_object() {
            return Err(crate::BuildError::Declaration(
                "payload must be an object".into(),
            ));
        }
        crate::Event::check_payload(payload)?;
        if payload.get(WITHHELD).is_some() {
            return Err(crate::BuildError::Declaration(format!(
                "payload field {WITHHELD} is reserved: readers take it as a withheld reading"
            )));
        }
        self.evaluate_fields(payload, class)
            .map_err(crate::BuildError::Declaration)
    }

    fn evaluate_fields(&self, payload: &Value, class: Class) -> Result<Evaluated, String> {
        let present = |field: &str| payload.get(field).filter(|v| !v.is_null());
        let equivalence_key = self
            .key_rule
            .as_ref()
            .ok_or("historical declaration has no rules")?
            .key(&self.kind.name, payload);
        let ts_orig = match self
            .time_rule
            .as_ref()
            .ok_or("historical declaration has no rules")?
        {
            TimeRule::Unknown => TsOrig::unknown(),
            TimeRule::InstantEvidence {
                field,
                evidence_field,
            } => {
                let evidence = payload
                    .get(evidence_field)
                    .and_then(|value| {
                        serde_json::from_value::<crate::event_types::work::WorkTimeQuality>(
                            value.clone(),
                        )
                        .ok()
                    })
                    .unwrap_or_default();
                if !evidence.is_instant() {
                    TsOrig::unknown()
                } else {
                    let at = present(field)
                        .map(|value| serde_json::from_value::<Timestamp>(value.clone()))
                        .transpose()
                        .map_err(|e| {
                            format!("invalid date-time at /{field} ({:?})", e.classify())
                        })?;
                    TsOrig::maybe(at, evidence.quality)
                        .with_precision(query_language::time::Precision::Instant)
                }
            }
            TimeRule::Inherited {
                field,
                evidence_field,
            } => {
                let quality = payload
                    .get(evidence_field)
                    .and_then(|value| value.get("quality"))
                    .cloned()
                    .and_then(|value| serde_json::from_value::<TimeQuality>(value).ok())
                    .unwrap_or(TimeQuality::Unknown);
                if quality == TimeQuality::Unknown {
                    TsOrig::unknown()
                } else {
                    TsOrig::maybe(
                        present(field)
                            .map(|value| serde_json::from_value::<Timestamp>(value.clone()))
                            .transpose()
                            .map_err(|e| {
                                format!("invalid date-time at /{field} ({:?})", e.classify())
                            })?,
                        quality,
                    )
                }
            }
            TimeRule::FirstPresent { fields, quality } => {
                match fields
                    .iter()
                    .find_map(|field| present(field).map(|v| (field, v)))
                {
                    None => TsOrig::unknown(),
                    Some((field, value)) => {
                        let at: Timestamp = serde_json::from_value(value.clone()).map_err(|e| {
                            format!("invalid date-time at /{field} ({:?})", e.classify())
                        })?;
                        if *quality == TimeQuality::Unknown {
                            return Err("known time needs a quality".into());
                        }
                        let time = TsOrig::known(at, *quality);
                        // The Goodreads export records a civil date, even though its
                        // registered payload carries that day's local lower bound.
                        if self.kind.name == "book.status" {
                            time.with_precision(query_language::time::Precision::Day)
                        } else {
                            time
                        }
                    }
                }
            }
        };
        let record_state = match self
            .removed_rule
            .as_ref()
            .ok_or("historical declaration has no rules")?
        {
            RemovedRule::WhenPresent { field } if present(field).is_some() => RecordState::Removed,
            RemovedRule::WhenTrue { field } => match present(field) {
                None | Some(Value::Bool(false)) => RecordState::Present,
                Some(Value::Bool(true)) => RecordState::Removed,
                _ => return Err(format!("expected boolean at /{field}")),
            },
            _ => RecordState::Present,
        };
        let mut owned_blobs = Vec::new();
        for rule in &self.owned_blobs {
            if let Some(field) = &rule.when {
                match present(field) {
                    None | Some(Value::Bool(false)) => continue,
                    Some(Value::Bool(true)) => {}
                    _ => return Err(format!("expected boolean at /{field}")),
                }
            }
            let blob = present(&rule.field)
                .and_then(Value::as_str)
                .ok_or_else(|| format!("expected blob name at /{}", rule.field))?;
            let size = present(&rule.size)
                .and_then(Value::as_u64)
                .ok_or_else(|| format!("expected blob size at /{}", rule.size))?;
            owned_blobs.push(OwnedBlob {
                blob: blob.into(),
                size,
            });
        }
        Ok(Evaluated {
            equivalence_key,
            ts_orig,
            record_state,
            owned_blobs,
            class,
        })
    }
}

#[cfg(test)]
mod tests;
