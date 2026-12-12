//! Admission's dirty-key marking, backed by the registered keyed derivations:
//! a changed event dirties the keys of every derivation that reads its type.
use serde_json::Value;
use sinex_derivations::{AnyKeyed, Env, KeyView};
use sinex_model::Timestamp;
use sinex_model::time_settings::TimeSettings;
use sinex_store::{DirtyKeys, KeyInput, OutputRange};
use std::collections::HashMap;
use std::sync::Arc;

pub(crate) struct Registered {
    by_input: HashMap<&'static str, Vec<Arc<dyn AnyKeyed>>>,
    by_name: HashMap<&'static str, Arc<dyn AnyKeyed>>,
    output_ranges: Vec<OutputRange>,
    time_settings: TimeSettings,
}

impl Registered {
    pub(crate) fn new(derivations: &[Arc<dyn AnyKeyed>], time_settings: TimeSettings) -> Self {
        let mut by_input = HashMap::<_, Vec<_>>::new();
        let mut by_name = HashMap::new();
        let mut output_ranges = Vec::new();
        for d in derivations {
            let name = d.name();
            by_name.insert(name, d.clone());
            for kind in d
                .inputs_types()
                .iter()
                .copied()
                .filter(|kind| d.reads_type(kind))
            {
                let readers = by_input.entry(kind).or_default();
                if !readers.last().is_some_and(|last| Arc::ptr_eq(last, d)) {
                    readers.push(d.clone());
                }
            }
            output_ranges.extend(d.output_ranges().iter().map(|range| OutputRange {
                derivation: name,
                output_type: range.output_type,
                start_field: range.start_field,
                end_field: range.end_field,
                open_field: range.open_field,
                fence_field: range.fence_field,
            }));
        }
        Self {
            by_input,
            by_name,
            output_ranges,
            time_settings,
        }
    }
}

impl DirtyKeys for Registered {
    fn reads_type(&self, kind: &str) -> bool {
        self.by_input.contains_key(kind)
    }
    fn keys(&self, event: &KeyInput<'_>) -> Vec<(String, Value)> {
        let Some(readers) = self.by_input.get(event.event_type) else {
            return Vec::new();
        };
        let view = KeyView {
            event_type: event.event_type,
            ts_orig: event.ts_orig.map(Timestamp),
            payload: event.payload,
        };
        let env = Env {
            now: Timestamp::now(),
            time_settings: self.time_settings.clone(),
            settings: Value::Null,
        };
        readers
            .iter()
            .flat_map(|d| {
                d.keys_for(&view, &env)
                    .into_iter()
                    .map(move |k| (d.name().to_string(), k))
            })
            .collect()
    }
    fn stores_inputs(&self, derivation: &str, key: &Value) -> bool {
        self.by_name
            .get(derivation)
            .is_some_and(|d| d.stores_inputs(key))
    }
    fn output_ranges(&self) -> Vec<OutputRange> {
        self.output_ranges.clone()
    }
    fn affected_ranges(&self, event: &KeyInput<'_>) -> Vec<sinex_store::AffectedRange> {
        let Some(readers) = self.by_input.get(event.event_type) else {
            return Vec::new();
        };
        let view = KeyView {
            event_type: event.event_type,
            ts_orig: event.ts_orig.map(Timestamp),
            payload: event.payload,
        };
        let env = Env {
            now: Timestamp::now(),
            time_settings: self.time_settings.clone(),
            settings: Value::Null,
        };
        readers
            .iter()
            .flat_map(|d| {
                d.affected_ranges(&view, &env)
                    .into_iter()
                    .map(move |range| sinex_store::AffectedRange {
                        derivation: d.name(),
                        output_type: range.output_type,
                        start: range.start.0,
                        end: range.end.0,
                    })
            })
            .collect()
    }

    fn nearby_inputs(&self, event: &KeyInput<'_>) -> Vec<sinex_model::derivation::InputQuery> {
        let Some(readers) = self.by_input.get(event.event_type) else {
            return Vec::new();
        };
        let view = KeyView {
            event_type: event.event_type,
            ts_orig: event.ts_orig.map(Timestamp),
            payload: event.payload,
        };
        let env = Env {
            now: Timestamp::now(),
            time_settings: self.time_settings.clone(),
            settings: Value::Null,
        };
        readers
            .iter()
            .filter_map(|d| d.nearby_inputs(&view, &env))
            .collect()
    }
}

#[cfg(test)]
mod tests;
