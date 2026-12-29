//! What a recompute would change, computed without admitting outputs.
//!
//! Keys and payload digests can identify protected data. The summary and
//! retained examples share one projection. Only a stored event can later
//! supply a payload, through the reader's ordinary visibility.
use super::Computation;
use serde::Serialize;
use serde_json::Value;
use sinex_model::{Class, Event};
use std::collections::{BTreeMap, VecDeque};

#[derive(Debug, Serialize)]
pub(crate) struct Side {
    pub event: Option<uuid::Uuid>,
    pub class: Class,
    #[cfg(test)]
    #[serde(skip)]
    pub payload: Value,
}

#[derive(Debug, Serialize)]
pub(crate) struct Example {
    #[serde(rename = "kind")]
    pub change: Change,
    pub event_type: String,
    pub changed_fields: Vec<&'static str>,
    pub old: Option<Side>,
    pub new: Option<Side>,
    #[cfg(test)]
    #[serde(skip)]
    pub key: Value,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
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

    fn note(&mut self, change: Change, _key: &Value, old: Option<Output>, new: Option<Output>) {
        let count = match change {
            Change::Added => &mut self.added,
            Change::Changed => &mut self.changed,
            Change::Removed => &mut self.removed,
        };
        *count += 1;
        if *count <= self.limit {
            let kind = new
                .as_ref()
                .or(old.as_ref())
                .expect("a change has an output")
                .kind;
            let mut changed_fields = Vec::new();
            if let (Some(before), Some(after)) = (&old, &new)
                && let Some(fields) = sinex_store::derivations::comparison_properties(kind)
            {
                for name in fields.keys() {
                    if before.payload.get(name) != after.payload.get(name) {
                        changed_fields.push(name.as_str());
                    }
                }
            }
            self.examples.push(Example {
                change,
                event_type: kind.to_owned(),
                changed_fields,
                #[cfg(test)]
                key: _key.clone(),
                old: old.map(|output| output.side(true)),
                new: new.map(|output| output.side(false)),
            });
        }
    }

    /// The examples as stored: references, never payloads.
    pub(super) fn stored_examples(&self) -> Value {
        serde_json::to_value(&self.examples).expect("comparison references serialize")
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
            #[cfg(test)]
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
        for example in self
            .stored_examples()
            .as_array()
            .expect("examples form a list")
        {
            writeln!(f, "  {example}")?;
        }
        Ok(())
    }
}
