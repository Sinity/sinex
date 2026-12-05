//! Capture writes and acknowledged batches update these counts without rereading a spool.
use serde_json::Value;
use sinex_model::json::JsonExt;
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, Weak};

#[derive(Default)]
pub struct Backlog {
    pub bytes: u64,
    pub frames: usize,
    pub error: Option<String>,
    pub capture_failures: usize,
    pub last_capture_failure: Option<String>,
    pub cursor: Value,
    pub media: BTreeMap<String, u64>,
    pub segments: BTreeMap<u64, u64>,
}

impl Backlog {
    pub fn captured_line(&mut self, segment: u64, bytes: u64) {
        *self.segments.entry(segment).or_default() += bytes;
        self.bytes += bytes;
    }

    pub fn captured_media(&mut self, stem: String, bytes: u64) {
        let previous = self.media.insert(stem, bytes).unwrap_or(0);
        self.bytes = self.bytes - previous + bytes;
    }

    pub fn acknowledged(&mut self, cursor: &Value) {
        if let Some(segment) = cursor.u64("segment") {
            while self
                .segments
                .first_key_value()
                .is_some_and(|(&index, _)| index < segment)
            {
                self.bytes -= self.segments.pop_first().unwrap().1;
            }
            if let Some(bytes) = self.segments.get_mut(&segment) {
                let prior_offset = if self.cursor.u64("segment") == Some(segment) {
                    line_offset(&self.cursor)
                } else {
                    0
                };
                let consumed = line_offset(cursor).saturating_sub(prior_offset).min(*bytes);
                *bytes -= consumed;
                self.bytes -= consumed;
            }
        } else if let Some(last) = cursor.str("last") {
            while self
                .media
                .first_key_value()
                .is_some_and(|(stem, _)| stem.as_str() <= last)
            {
                self.bytes -= self.media.pop_first().unwrap().1;
            }
        }
        self.cursor = cursor.clone();
    }
}

pub fn line_offset(cursor: &Value) -> u64 {
    cursor
        .pointer("/inner/offset")
        .and_then(Value::as_u64)
        .unwrap_or(0)
}

pub type Counter = Arc<Mutex<Backlog>>;
type Registry = HashMap<PathBuf, Weak<Mutex<Backlog>>>;

fn registry() -> &'static Mutex<Registry> {
    static REGISTRY: OnceLock<Mutex<Registry>> = OnceLock::new();
    REGISTRY.get_or_init(Mutex::default)
}

/// Install before capture starts, with lengths from the existing files.
pub fn register(path: &Path, backlog: Backlog) -> Counter {
    let counter = Arc::new(Mutex::new(backlog));
    let mut registry = registry().lock().unwrap();
    registry.retain(|_, counter| counter.strong_count() > 0);
    registry.insert(path.to_owned(), Arc::downgrade(&counter));
    counter
}

pub(super) fn counter(path: &Path) -> Option<Counter> {
    registry().lock().unwrap().get(path).and_then(Weak::upgrade)
}

#[cfg(test)]
mod tests;
