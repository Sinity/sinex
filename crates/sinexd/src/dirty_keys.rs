//! Admission's dirty-key marking, backed by the registered keyed derivations:
//! a changed event dirties the keys of every derivation that reads its type.
//!
//! The writer keeps in memory the positions at which a running operation's
//! batches dirtied keys; an abandoned operation is not resumed, so a durable
//! hold would block its keys forever. A version switch with no result in
//! `core.operations` holds its derivation until it ends. The runner passes
//! over a key last dirtied at a held position and every key of a switching
//! derivation. A driver that ends without ending its operation releases its
//! holds through the writer after any batch it queued. A restore dirties only
//! keys that still select the restored output and that this daemon computes.
use serde_json::Value;
use sinex_derivations::{AnyKeyed, Env, KeyView};
use sinex_model::Timestamp;
use sinex_model::time_settings::TimeSettings;
use sinex_store::{DirtyKeys, KeyInput};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

pub(crate) struct Registered {
    by_input: HashMap<&'static str, Vec<Arc<dyn AnyKeyed>>>,
    by_name: HashMap<&'static str, Arc<dyn AnyKeyed>>,
    time_settings: TimeSettings,
    deferred: HashMap<&'static str, AtomicBool>,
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
            deferred: Default::default(),
        }
    }

    /// Keep marking every key. An unselected, disabled producer has no
    /// reader for its membership list until the first full discovery.
    pub(crate) fn defer_unselected(
        mut self,
        active: &[Arc<dyn AnyKeyed>],
        selected: &[(String, i64)],
    ) -> Self {
        self.deferred = self
            .by_name
            .values()
            .filter(|d| {
                d.stores_all_inputs()
                    && !active.iter().any(|a| a.name() == d.name())
                    && !selected.iter().any(|(name, _)| name == d.name())
            })
            .map(|d| (d.name(), AtomicBool::new(true)))
            .collect();
        self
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
    fn begin_storing_inputs(&self, derivation: &str) {
        if let Some(deferred) = self.deferred.get(derivation) {
            deferred.store(false, Ordering::Relaxed);
        }
    }
    fn stores_inputs(&self, derivation: &str, key: &Value) -> bool {
        !self
            .deferred
            .get(derivation)
            .is_some_and(|flag| flag.load(Ordering::Relaxed))
            && self
                .by_name
                .get(derivation)
                .is_some_and(|d| d.stores_inputs(key))
    }
    fn computes(&self, derivation: &str) -> bool {
        self.by_name.contains_key(derivation)
    }
    fn input_types(&self, derivation: &str) -> &'static [&'static str] {
        self.by_name
            .get(derivation)
            .map(|d| d.inputs_types())
            .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests;
