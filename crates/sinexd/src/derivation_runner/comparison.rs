//! What a recompute would change, computed without admitting outputs.
//!
//! A comparison outlives the readings it describes and is read by callers
//! with fewer grants than the producer, so what it keeps and shows of an
//! output is a reference: the stored output's ID, the class and a hash of
//! each payload. An old payload is read through the caller's visibility when
//! the comparison is read, and is gone once its reading is tombstoned.
use super::Computation;
use serde_json::Value;
use sinex_model::{Class, Event};
use std::collections::{BTreeMap, VecDeque};

/// One output on either side of a change. The payload stays in memory for
/// the computation that made it; it is never stored or shown.
#[derive(Debug)]
pub(crate) struct Side {
    /// The stored output, for an old one.
    pub event: Option<uuid::Uuid>,
    pub class: Class,
    pub payload: Value,
}

impl Side {
    fn reference(&self) -> Value {
        serde_json::json!({
            "event": self.event,
            "class": self.class,
            "hash": payload_hash(&self.payload),
        })
    }
}

#[derive(Debug)]
pub(crate) struct Example {
    pub change: Change,
    pub key: Value,
    pub old: Option<Side>,
    pub new: Option<Side>,
}

fn payload_hash(payload: &Value) -> String {
    blake3::hash(&serde_json::to_vec(payload).expect("payloads serialize"))
        .to_hex()
        .to_string()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Change {
    Added,
    Changed,
    Removed,
}

/// What a recompute would change.
#[derive(Debug, Default)]
pub(crate) struct Comparison {
    /// The stored comparison's ID.
    pub id: Option<i64>,
    pub keys: usize,
    /// Keys compared while their stored outputs were older than their newest
    /// inputs: a dirty key, or a per-event input after the saved position.
    /// Their differences may come from those inputs, not from the version.
    pub behind: usize,
    pub refused: usize,
    pub refusal_reasons: Vec<String>,
    pub same: usize,
    pub added: usize,
    pub changed: usize,
    pub removed: usize,
    /// The first few changes of each kind.
    pub examples: Vec<Example>,
    pub(super) limit: usize,
}

impl Comparison {
    /// A refusal accounts for the key but says nothing about its old outputs.
    pub(super) fn account<T>(&mut self, behind: bool, result: Computation<T>) -> Option<T> {
        self.keys += 1;
        self.behind += usize::from(behind);
        match result {
            Computation::Outputs(outputs) => Some(outputs),
            Computation::Refused(reason) => {
                self.refused += 1;
                if self.refusal_reasons.len() < self.limit.clamp(1, 5)
                    && !self.refusal_reasons.contains(&reason)
                {
                    self.refusal_reasons.push(reason);
                }
                None
            }
        }
    }

    pub(super) fn outputs<'a>(
        &mut self,
        key: &Value,
        old: impl Iterator<Item = Output<'a>>,
        new: &'a [Event],
    ) {
        // A trial already fixes the producer. Pair occurrences within the
        // remaining identity, including outputs without an equivalence key.
        let mut prior = BTreeMap::new();
        for output in old {
            prior
                .entry((output.kind, output.identity))
                .or_insert_with(VecDeque::new)
                .push_back(output);
        }
        for output in new.iter().map(event_value) {
            match prior
                .get_mut(&(output.kind, output.identity))
                .and_then(VecDeque::pop_front)
            {
                None => self.note(Change::Added, key, None, Some(output)),
                Some(previous) if previous.payload == output.payload => self.same += 1,
                Some(previous) => self.note(Change::Changed, key, Some(previous), Some(output)),
            }
        }
        for output in prior.into_values().flatten() {
            self.note(Change::Removed, key, Some(output), None);
        }
    }

    fn note(&mut self, change: Change, key: &Value, old: Option<Output>, new: Option<Output>) {
        let count = match change {
            Change::Added => &mut self.added,
            Change::Changed => &mut self.changed,
            Change::Removed => &mut self.removed,
        };
        *count += 1;
        if *count <= self.limit {
            self.examples.push(Example {
                change,
                key: key.clone(),
                old: old.map(|output| output.side(true)),
                new: new.map(|output| output.side(false)),
            });
        }
    }

    /// The examples as stored: references, never payloads.
    pub(super) fn stored_examples(&self) -> Value {
        self.examples
            .iter()
            .map(|example| {
                serde_json::json!({
                    "kind": format!("{:?}", example.change).to_lowercase(),
                    "key": example.key,
                    "old": example.old.as_ref().map(Side::reference),
                    "new": example.new.as_ref().map(Side::reference),
                })
            })
            .collect()
    }
}

/// One output as the comparison pairs it.
pub(super) struct Output<'a> {
    pub kind: &'a str,
    pub identity: Option<&'a str>,
    pub event: uuid::Uuid,
    pub class: Class,
    pub payload: &'a Value,
}

impl Output<'_> {
    fn side(&self, stored: bool) -> Side {
        Side {
            event: stored.then_some(self.event),
            class: self.class,
            payload: self.payload.clone(),
        }
    }
}

pub(super) fn event_value(event: &Event) -> Output<'_> {
    Output {
        kind: &event.event_type,
        identity: event.equivalence_key.as_ref().map(|k| k.0.as_str()),
        event: event.id.0,
        class: event.class,
        payload: &event.payload,
    }
}

impl std::fmt::Display for Comparison {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(id) = self.id {
            writeln!(f, "comparison {id}")?;
        }
        writeln!(
            f,
            "keys {} | behind their inputs {} | outputs unchanged {} | added {} | changed {} | removed {} | refused {}",
            self.keys, self.behind, self.same, self.added, self.changed, self.removed, self.refused
        )?;
        for reason in &self.refusal_reasons {
            writeln!(f, "  {reason}")?;
        }
        for example in &self.examples {
            writeln!(f, "{:?} at {}", example.change, example.key)?;
            if let Some(old) = &example.old {
                writeln!(f, "  old {}", old.reference())?;
            }
            if let Some(new) = &example.new {
                writeln!(f, "  new {}", new.reference())?;
            }
        }
        Ok(())
    }
}
