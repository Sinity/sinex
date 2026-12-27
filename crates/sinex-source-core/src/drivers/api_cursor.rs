//! `ApiCursor`: something asked for what changed since a cursor or page token
//! (a web API, a local repository's refs, a mail server). Each answer is
//! stored as one material: its records as JSON lines, exactly as the parser
//! reads them, with the cursor that asked for them in the manifest.
//!
//! A cursor can be large (every ref of a repository) and changes little
//! between answers, so a part's manifest records it as an exact change from
//! the cursor recorded for the previous part (`asked_with_change`), with
//! the BLAKE3 digest of its canonical JSON (`asked_with_blake3`). The first
//! part of an input, and every `cursor_delta::FULL_CURSOR_EVERY`-th part,
//! records it whole (`asked_with`), which bounds how far back a reader walks
//! `previous_part`.
//!
//! The cursor advances only when the whole answer is stored: a crash between
//! batches of one answer asks again from the old cursor, and what was already
//! stored comes back as repeats.
use super::{Acquired, DriverError, NewMaterial};
use crate::binding::Reader;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sinex_model::cursor_delta;
use sinex_model::{InputRef, MaterialId, ObservationFacts, RevisionChange, Timestamp};

/// One answer: its records, and the cursor to ask from next time.
pub struct Page {
    pub records: Vec<Map<String, Value>>,
    pub next: Value,
}

/// What a source implements to be read through `ApiCursor`.
pub trait Api {
    fn stage_from(&mut self, inputs: crate::input::InputAccess) -> Result<(), String> {
        inputs.require_local()
    }

    fn input(&self) -> InputRef;
    /// Everything new since `cursor` (`Null` the first time).
    fn fetch(&self, cursor: &Value) -> Result<Page, DriverError>;
    /// Whether `fetch` waits for a service on the network ([`Reader::remote`]).
    /// Many of these read a local file or repository, so each says.
    fn remote(&self) -> bool;
    /// Whether the last `fetch` held off and asked nothing.
    fn held(&self) -> bool {
        false
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cursor {
    /// The source's own cursor.
    pub api: Value,
    pub material: Option<MaterialId>,
    pub part_index: u32,
    #[serde(default)]
    pub last_order: i64,
    /// The cursor recorded for `material`, the base of the next part's change.
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub material_asked_with: Value,
}

pub struct ApiCursor<A> {
    pub api: A,
}

impl<A: Api + Send> Reader for ApiCursor<A> {
    fn stage_from(&mut self, inputs: crate::input::InputAccess) -> Result<(), String> {
        self.api.stage_from(inputs)
    }

    fn looked(&self) -> bool {
        !self.api.held()
    }

    fn remote(&self) -> bool {
        self.api.remote()
    }

    fn poll(&mut self, cursor: &Value) -> Result<Acquired, DriverError> {
        let previous: Cursor = if cursor.is_null() {
            Cursor::default()
        } else {
            serde_json::from_value(cursor.clone())
                .map_err(|e| DriverError::Cursor(e.to_string()))?
        };
        let asked_at = Timestamp::now();
        let page = self.api.fetch(&previous.api)?;
        let observation = ObservationFacts {
            observed_at: Some(asked_at),
            changed: !page.records.is_empty(),
            ..Default::default()
        };
        if page.records.is_empty() {
            let unchanged = Cursor {
                api: page.next,
                ..previous
            };
            return Ok(Acquired {
                memory: None,
                input: self.api.input(),
                observation,
                revision: RevisionChange::Same,
                material: None,
                cursor_without_material: serde_json::to_value(unchanged)
                    .expect("cursor serializes"),
            });
        }
        let mut bytes = Vec::new();
        let mut records = Vec::with_capacity(page.records.len());
        for record in page.records {
            let start = bytes.len();
            serde_json::to_writer(&mut bytes, &Value::Object(record))
                .expect("JSON object serializes");
            bytes.push(b'\n');
            records.push((start, bytes.len()));
        }
        let id = MaterialId::new();
        let part_index = if previous.material.is_some() {
            previous.part_index + 1
        } else {
            0
        };
        let now_ns = i64::try_from(asked_at.unix_ns()).unwrap_or(i64::MAX);
        let base = now_ns.max(previous.last_order.saturating_add(1));
        let mut manifest = json!({
            "media_type": "application/x-ndjson",
            "asked_at_ns": now_ns,
            "order_base": base,
        });
        let base_cursor = &previous.material_asked_with;
        if previous.material.is_some()
            && !base_cursor.is_null()
            && cursor_delta::records_change(part_index)
        {
            manifest["asked_with_change"] = cursor_delta::diff(base_cursor, &previous.api);
            manifest["asked_with_blake3"] = json!(cursor_delta::digest(&previous.api));
        } else {
            manifest["asked_with"] = previous.api.clone();
        }
        let manifest = sinex_model::Manifest::from_json(manifest);
        let length = bytes.len();
        let next = page.next;
        let old = previous.api.clone();
        let asked_with = previous.api;
        let cursor_at = move |end: usize| -> Value {
            let complete = end >= length;
            serde_json::to_value(Cursor {
                // Until the whole answer is stored, the next poll asks again.
                api: if complete { next.clone() } else { old.clone() },
                material: Some(id),
                part_index,
                last_order: base.saturating_add(end as i64),
                material_asked_with: asked_with.clone(),
            })
            .expect("cursor serializes")
        };
        Ok(Acquired {
            memory: None,
            input: self.api.input(),
            observation,
            revision: RevisionChange::Snapshot,
            material: Some(NewMaterial {
                id,
                bytes,
                stored: None,
                records,
                part_index,
                previous_part: previous.material,
                reading_order: super::reading_order(&manifest),
                manifest,
                cursor_at: Box::new({
                    let cursor = cursor_at;
                    move |end| Ok(cursor(end))
                }),
                aligned: false,
                removed: Vec::new(),

                owned_files: Vec::new(),
            }),
            cursor_without_material: Value::Null,
        })
    }
}

#[cfg(test)]
mod tests;
