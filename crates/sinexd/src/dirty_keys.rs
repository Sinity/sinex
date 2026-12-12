//! Admission's dirty-key marking, backed by the registered keyed derivations:
//! a changed event dirties the keys of every derivation that reads its type.
use serde_json::Value;
use sinex_derivations::{AnyKeyed, Env, KeyView};
use sinex_model::Timestamp;
use sinex_model::derivation::{AffectedRange, OutputRange};
use sinex_model::time_settings::TimeSettings;
use sinex_store::{DirtyKeys, KeyInput};
use std::collections::HashMap;
use std::sync::Arc;

pub(crate) struct Registered {
    by_input: HashMap<&'static str, Vec<Arc<dyn AnyKeyed>>>,
    by_name: HashMap<&'static str, Arc<dyn AnyKeyed>>,
    time_settings: TimeSettings,
}

impl Registered {
    pub(crate) fn new(derivations: &[Arc<dyn AnyKeyed>], time_settings: TimeSettings) -> Self {
        let mut by_input = HashMap::<_, Vec<_>>::new();
        let mut by_name = HashMap::new();
        for d in derivations {
            by_name.insert(d.name(), d.clone());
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
        }
        Self {
            by_input,
            by_name,
            time_settings,
        }
    }

    fn collect<I: IntoIterator>(
        &self,
        event: &KeyInput<'_>,
        select: impl Fn(&dyn AnyKeyed, &KeyView<'_>, &Env) -> I,
    ) -> Vec<I::Item> {
        let Some(readers) = self.by_input.get(event.event_type) else {
            return Vec::new();
        };
        let view = KeyView {
            event_type: event.event_type,
            ts_orig: event.ts_orig.map(Timestamp),
            payload: event.payload,
        };
        let env = Env::at(Timestamp::now(), self.time_settings.clone());
        readers
            .iter()
            .flat_map(|d| select(d.as_ref(), &view, &env))
            .collect()
    }
}

impl DirtyKeys for Registered {
    fn reads_type(&self, kind: &str) -> bool {
        self.by_input.contains_key(kind)
    }
    fn keys(&self, event: &KeyInput<'_>) -> Vec<(String, Value)> {
        self.collect(event, |d, view, env| {
            let name = d.name();
            d.keys_for(view, env)
                .into_iter()
                .map(move |key| (name.to_owned(), key))
        })
    }
    fn stores_inputs(&self, derivation: &str, key: &Value) -> bool {
        self.by_name
            .get(derivation)
            .is_some_and(|d| d.stores_inputs(key))
    }
    fn input_types(&self, derivation: &str) -> &'static [&'static str] {
        self.by_name
            .get(derivation)
            .map(|d| d.inputs_types())
            .unwrap_or_default()
    }
    fn output_ranges(&self, derivation: &str) -> &'static [OutputRange] {
        self.by_name
            .get(derivation)
            .map(|d| d.output_ranges())
            .unwrap_or_default()
    }
    fn affected_ranges(&self, event: &KeyInput<'_>) -> Vec<(&'static str, AffectedRange)> {
        self.collect(event, |d, view, env| {
            let name = d.name();
            d.affected_ranges(view, env)
                .into_iter()
                .map(move |range| (name, range))
        })
    }

    fn nearby_inputs(&self, event: &KeyInput<'_>) -> Vec<sinex_model::derivation::InputQuery> {
        self.collect(event, |d, view, env| d.nearby_inputs(view, env))
    }
}

#[cfg(test)]
mod tests;
