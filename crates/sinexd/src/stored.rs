//! A stored material's records read through one verified reader. Sealed bodies
//! stay off disk.
use crate::{Error, Result};
use sinex_source_core::shared_pass::ReadSeek;
use sinex_source_core::{Framer, drivers};
use std::io::{Read, Seek, SeekFrom};
use std::sync::Mutex;
pub(crate) type ReadCheck = std::sync::Arc<dyn Fn() -> Result<()> + Send + Sync>;

pub(crate) struct StoredReader {
    reader: Mutex<Box<dyn ReadSeek>>,
    length: u64,
}
impl StoredReader {
    pub(crate) fn new(reader: impl Read + Seek + Send + 'static, length: u64) -> Self {
        Self {
            reader: Mutex::new(Box::new(reader)),
            length,
        }
    }
    pub(crate) fn checked(
        reader: impl Read + Seek + Send + 'static,
        length: u64,
        check: impl FnMut() -> std::io::Result<()> + Send + 'static,
    ) -> Self {
        Self::new(ValidatedReader { reader, check }, length)
    }
    pub(crate) fn records(
        &self,
        manifest: &sinex_model::Manifest,
        framer: Framer,
    ) -> Result<Vec<(usize, usize)>> {
        let mut reader = self
            .reader
            .lock()
            .map_err(|error| Error::internal(format!("stored reader poisoned: {error}")))?;
        reader.rewind()?;
        drivers::stored_records_from(manifest, &mut *reader, framer).map_err(Error::from)
    }
}
impl sinex_source_core::drain::RecordRead for StoredReader {
    fn length(&self) -> u64 {
        self.length
    }
    fn read_exact_at(&self, start: u64, bytes: &mut [u8]) -> std::io::Result<()> {
        let mut reader = self
            .reader
            .lock()
            .map_err(|error| std::io::Error::other(format!("stored reader poisoned: {error}")))?;
        reader.seek(SeekFrom::Start(start))?;
        reader.read_exact(bytes)
    }
}

struct ValidatedReader<R, C> {
    reader: R,
    check: C,
}
impl<R: Read, C: FnMut() -> std::io::Result<()>> Read for ValidatedReader<R, C> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        (self.check)()?;
        self.reader.read(out)
    }
}
impl<R: Seek, C: FnMut() -> std::io::Result<()>> Seek for ValidatedReader<R, C> {
    fn seek(&mut self, from: SeekFrom) -> std::io::Result<u64> {
        (self.check)()?;
        self.reader.seek(from)
    }
}

#[cfg(test)]
mod tests;
