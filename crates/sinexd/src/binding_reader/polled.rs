//! A polled reader keeps its state when its owned blocking poll returns.
use crate::{Error, Result};
use serde_json::Value;
use sinex_source_core::{Reader, StoredMaterial, drivers};
use std::sync::{Arc, Mutex};

pub(crate) struct PolledReader {
    reader: Arc<Mutex<Box<dyn Reader>>>,
    /// Where a binding with no committed position starts: after the history
    /// its input held when first seen, which waits for acceptance.
    pub(crate) start: Option<Value>,
}

impl PolledReader {
    pub(super) fn new(reader: Box<dyn Reader>) -> Self {
        Self {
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
                .map_err(|_| Error::internal("the reader stopped in a panic"))?
                .follow_from()
                .map_err(Error::from)
        })
        .await?
    }

    pub(crate) async fn acquire(
        &self,
        cursor: Value,
        priority: crate::writer::Priority,
    ) -> Result<(drivers::Acquired, bool, bool)> {
        let cursor = match (&self.start, cursor) {
            (Some(start), Value::Null) => start.clone(),
            (_, cursor) => cursor,
        };
        let reader = self.reader.clone();
        crate::submit::blocking::run(priority, move || {
            let mut reader = reader
                .lock()
                .map_err(|_| Error::internal("the reader stopped in a panic"))?;
            let acquired = reader.poll(&cursor)?;
            let more = reader.has_more();
            Ok::<_, Error>((acquired, more, reader.looked()))
        })
        .await?
    }

    pub(super) fn as_mut(&mut self) -> &mut dyn Reader {
        self
    }
}

impl Reader for PolledReader {
    fn append_file_facts(&self) -> Option<sinex_model::ObservationFacts> {
        self.reader
            .lock()
            .expect("reader state")
            .append_file_facts()
    }

    fn spool(&self) -> Option<drivers::spool_health::Spool> {
        self.reader.lock().expect("reader state").spool()
    }

    fn history_from(&self, cursor: &Value) -> Option<sinex_model::MaterialId> {
        self.reader
            .lock()
            .expect("reader state")
            .history_from(cursor)
    }
    fn restore(
        &mut self,
        cursor: &Value,
        material: StoredMaterial,
    ) -> Result<bool, drivers::DriverError> {
        self.reader
            .lock()
            .expect("reader state")
            .restore(cursor, material)
    }
    fn restore_memory(
        &mut self,
        memory: &[u8],
        memory_part: Option<&sinex_model::MaterialRef>,
        admitted: Option<u64>,
    ) -> Result<bool, drivers::DriverError> {
        self.reader
            .lock()
            .expect("reader state")
            .restore_memory(memory, memory_part, admitted)
    }
    fn restored(&mut self) -> Result<(), drivers::DriverError> {
        self.reader.lock().expect("reader state").restored()
    }
    fn follow_from(&mut self) -> Result<Option<Value>, drivers::DriverError> {
        self.reader.lock().expect("reader state").follow_from()
    }
    fn poll(&mut self, cursor: &Value) -> Result<drivers::Acquired, drivers::DriverError> {
        self.reader.lock().expect("reader state").poll(cursor)
    }
    fn looked(&self) -> bool {
        self.reader.lock().expect("reader state").looked()
    }
    fn has_more(&self) -> bool {
        self.reader.lock().expect("reader state").has_more()
    }
    fn committed(&mut self, cursor: &Value) -> Result<usize, drivers::DriverError> {
        self.reader.lock().expect("reader state").committed(cursor)
    }
}

#[cfg(test)]
mod tests;
