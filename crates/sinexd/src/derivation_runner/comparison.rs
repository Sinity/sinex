//! What a recompute would change, computed without admitting outputs.
use super::Computation;
use serde_json::Value;
use sinex_model::Event;
use std::borrow::Cow;
use std::collections::BTreeMap;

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
    /// (kind, key, old payload, new payload) for the first few of each kind.
    pub examples: Vec<(Change, Value, Option<Value>, Option<Value>)>,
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
        old: impl Iterator<Item = (&'a str, Option<&'a str>, &'a Value)>,
        new: &'a [Event],
    ) {
        fn indexed<'a>(
            rows: impl Iterator<Item = (&'a str, Option<&'a str>, &'a Value)>,
        ) -> BTreeMap<Cow<'a, str>, &'a Value> {
            rows.enumerate()
                .map(|(i, (kind, key, payload))| {
                    (
                        key.map_or_else(|| Cow::Owned(format!("{kind}:{i}")), Cow::Borrowed),
                        payload,
                    )
                })
                .collect()
        }
        let mut old = indexed(old);
        for (id, payload) in indexed(new.iter().map(event_value)) {
            match old.remove(&id) {
                None => self.note(Change::Added, key, None, Some(payload)),
                Some(previous) if previous == payload => self.same += 1,
                Some(previous) => self.note(Change::Changed, key, Some(previous), Some(payload)),
            }
        }
        for payload in old.into_values() {
            self.note(Change::Removed, key, Some(payload), None);
        }
    }

    fn note(&mut self, kind: Change, key: &Value, old: Option<&Value>, new: Option<&Value>) {
        let count = match kind {
            Change::Added => &mut self.added,
            Change::Changed => &mut self.changed,
            Change::Removed => &mut self.removed,
        };
        *count += 1;
        if *count <= self.limit {
            self.examples
                .push((kind, key.clone(), old.cloned(), new.cloned()));
        }
    }

    pub(super) fn stored_examples(&self) -> Value {
        self.examples
            .iter()
            .map(|(kind, key, old, new)| {
                serde_json::json!({
                    "kind": format!("{kind:?}").to_lowercase(),
                    "key": key,
                    "old": old,
                    "new": new,
                })
            })
            .collect()
    }
}

pub(super) fn event_value(event: &Event) -> (&str, Option<&str>, &Value) {
    (
        &event.event_type,
        event.equivalence_key.as_ref().map(|k| k.0.as_str()),
        &event.payload,
    )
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
        for (kind, key, old, new) in &self.examples {
            writeln!(f, "{kind:?} at {key}")?;
            if let Some(old) = old {
                writeln!(f, "  old {old}")?;
            }
            if let Some(new) = new {
                writeln!(f, "  new {new}")?;
            }
        }
        Ok(())
    }
}
