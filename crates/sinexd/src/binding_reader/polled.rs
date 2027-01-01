//! A polled reader keeps its state when its owned blocking poll returns.
use crate::{Error, Result};
use serde_json::Value;
use sinex_source_core::{Reader, StoredMaterial, drivers};
use std::sync::{Arc, Mutex};

pub(crate) struct PolledReader {
    reader: Arc<Mutex<Box<dyn Reader>>>,
    /// The reader's [`Reader::remote`], known without waiting for a poll.
    pub(crate) remote: bool,
    pub(crate) provider_history: bool,
    /// Where a binding with no committed position starts: after the history
    /// its input held when first seen, which waits for acceptance.
    pub(crate) start: Option<Value>,
}

impl PolledReader {
    pub(super) fn new(reader: Box<dyn Reader>) -> Self {
        Self {
            remote: reader.remote() || reader.provider_history(),
            provider_history: reader.provider_history(),
            reader: Arc::new(Mutex::new(reader)),
            start: None,
        }
    }

    /// The reader's [`Reader::follow_from`], computed on a blocking worker:
    /// it may read the whole input once.
    pub(crate) async fn follow_from(&self) -> Result<Option<Value>> {
        let reader = self.reader.clone();
        crate::submit::blocking::run(crate::writer::Priority::Bulk, move || {
            reader
                .lock()
                .map_err(|error| Error::internal(format!("{STOPPED}: {error}")))?
                .follow_from(sinex_model::Timestamp::now)
                .map_err(Error::from)
        })
        .await?
    }

    pub(crate) async fn acquire(
        &self,
        cursor: Value,
        priority: crate::writer::Priority,
    ) -> Result<Option<(drivers::Acquired, bool)>> {
        let cursor = match (&self.start, cursor) {
            (Some(start), Value::Null) => start.clone(),
            (_, cursor) => cursor,
        };
        let reader = self.reader.clone();
        crate::submit::blocking::run(priority, move || {
            let mut reader = reader
                .lock()
                .map_err(|error| Error::internal(format!("{STOPPED}: {error}")))?;
            let acquired = if priority == crate::writer::Priority::Live {
                let turn = reader.poll_live(
                    sinex_model::Timestamp::now,
                    &cursor,
                    std::time::Instant::now(),
                )?;
                let std::ops::ControlFlow::Continue(acquired) = turn else {
                    return Ok(None);
                };
                acquired
            } else {
                reader.poll(sinex_model::Timestamp::now, &cursor)?
            };
            Ok::<_, Error>(reader.looked().then(|| (acquired, reader.has_more())))
        })
        .await?
    }

    pub(super) fn as_mut(&mut self) -> &mut dyn Reader {
        self
    }
}

/// A poll that panicked leaves the lock poisoned. The reader's state is then
/// unknown, so this binding reports that failure on every later call instead
/// of panicking the binding runner and with it the daemon.
const STOPPED: &str = "the reader stopped in a panic";

impl PolledReader {
    fn state(&self) -> Result<std::sync::MutexGuard<'_, Box<dyn Reader>>, drivers::DriverError> {
        self.reader
            .lock()
            .map_err(|error| drivers::DriverError::Read(format!("{STOPPED}: {error}")))
    }
}

impl Reader for PolledReader {
    fn append_file_facts(&self) -> Option<sinex_model::ObservationFacts> {
        self.state().ok()?.append_file_facts()
    }

    fn line_input(&self) -> Option<sinex_model::InputRef> {
        self.state().ok()?.line_input()
    }

    fn spool(&self) -> Option<drivers::spool_health::Spool> {
        self.state().ok()?.spool()
    }

    fn history_from(&self, cursor: &Value) -> Option<sinex_model::MaterialId> {
        self.state().ok()?.history_from(cursor)
    }
    fn restore(
        &mut self,
        cursor: &Value,
        material: StoredMaterial,
    ) -> Result<bool, drivers::DriverError> {
        self.state()?.restore(cursor, material)
    }
    fn restore_memory(
        &mut self,
        memory: &[u8],
        memory_part: Option<&sinex_model::MaterialRef>,
        admitted: Option<u64>,
    ) -> Result<bool, drivers::DriverError> {
        self.state()?.restore_memory(memory, memory_part, admitted)
    }
    fn restored(&mut self) -> Result<(), drivers::DriverError> {
        self.state()?.restored()
    }
    fn follow_from(
        &mut self,
        clock: sinex_source_core::Clock,
    ) -> Result<Option<Value>, drivers::DriverError> {
        self.state()?.follow_from(clock)
    }
    fn poll(
        &mut self,
        clock: sinex_source_core::Clock,
        cursor: &Value,
    ) -> Result<drivers::Acquired, drivers::DriverError> {
        self.state()?.poll(clock, cursor)
    }
    fn looked(&self) -> bool {
        self.state().is_ok_and(|reader| reader.looked())
    }
    fn has_more(&self) -> bool {
        self.state().is_ok_and(|reader| reader.has_more())
    }
    fn committed(&mut self, cursor: &Value) -> Result<usize, drivers::DriverError> {
        self.state()?.committed(cursor)
    }
    fn release_spool(
        &mut self,
        cursor: &Value,
        held: &std::collections::HashSet<&std::ffi::OsStr>,
    ) -> Result<usize, drivers::DriverError> {
        self.state()?.release_spool(cursor, held)
    }
}

#[cfg(test)]
mod tests;
