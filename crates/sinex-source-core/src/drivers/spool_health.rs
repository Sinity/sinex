//! Capture writes and acknowledged batches update these counts without rereading a spool.
use serde_json::Value;
use sinex_model::json::JsonExt;
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, Weak};

/// The cursor and file layout of a capture-owned spool, reported by its reader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Spool {
    Lines,
    Pcapng,
    Segments,
}

impl Spool {
    /// Does this cursor describe an initial poll before any material?
    pub fn empty_cursor(self, cursor: &Value) -> bool {
        if cursor.is_null() {
            return true;
        }
        match self {
            Self::Pcapng => serde_json::from_value::<super::segments::Cursor>(cursor.clone())
                .is_ok_and(|c| c.material.is_none() && line_offset(cursor) == 0),
            Self::Lines => serde_json::from_value::<super::live_stream::Cursor>(cursor.clone())
                .is_ok_and(|cursor| {
                    cursor.last_material.is_none()
                        && cursor.part_base == 0
                        && (cursor.inner.is_null()
                            || serde_json::from_value::<super::append_file::Cursor>(cursor.inner)
                                .is_ok_and(|inner| {
                                    inner.material.is_none()
                                        && inner.offset == 0
                                        && inner.size == 0
                                        && inner.part_index == 0
                                }))
                }),
            Self::Segments => serde_json::from_value::<super::media::Cursor>(cursor.clone())
                .is_ok_and(|cursor| {
                    cursor.material.is_none() && cursor.last.is_none() && cursor.part_index == 0
                }),
        }
    }

    /// Count bytes after the acknowledged cursor using only file metadata.
    pub fn backlog(self, spool: &Path, cursor: &Value) -> std::io::Result<Backlog> {
        let mut backlog = Backlog::default();
        if self == Self::Segments {
            let last = cursor.str("last");
            for (stem, path) in super::media::complete(spool)? {
                if last.is_some_and(|last| stem.as_str() <= last) {
                    continue;
                }
                let length = match std::fs::metadata(path) {
                    Ok(metadata) => metadata.len(),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(error) => return Err(error),
                };
                let sidecar = std::fs::metadata(spool.join(format!("{stem}.json")))?;
                backlog.captured_media(stem, length + sidecar.len());
            }
        } else {
            let segment = cursor.u64("segment").unwrap_or(0);
            let segments: Vec<_> = if self == Self::Pcapng {
                super::segments::segments(spool)?
                    .into_iter()
                    .map(|i| (i, "pcapng"))
                    .collect()
            } else {
                super::live_stream::list(spool, &crate::input::InputAccess::Local)?
                    .into_iter()
                    .map(|(i, native)| (i, if native { "stream" } else { "ndjson" }))
                    .collect()
            };
            for (index, extension) in segments {
                if index < segment {
                    continue;
                }
                let path = spool.join(format!("{index:012}.{extension}"));
                let length = match std::fs::metadata(path) {
                    Ok(metadata) => metadata.len(),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(error) => return Err(error),
                };
                let start = if index == segment {
                    line_offset(cursor)
                } else {
                    0
                };
                backlog.captured_line(index, length.saturating_sub(start));
            }
        }
        Ok(backlog)
    }
}

#[derive(Default)]
pub struct Backlog {
    pub bytes: u64,
    pub frames: usize,
    /// Capture or configuration failures stop publication for this binding.
    pub error: Option<String>,
    /// Retried locally while the capture thread keeps writing.
    pub publisher_error: Option<String>,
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
