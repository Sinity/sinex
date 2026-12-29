//! A poll prepares one encoded file per material. The original spool keeps
//! the bytes until acknowledgment, and placing it in the frame makes its copy durable.
use super::*;
use hashed_blobs::{EncodedBlob, Preparation};
use std::collections::HashMap;
use std::sync::Mutex;

/// The encoded bytes stay in a temporary file until linked. The descriptor
/// is only needed by this poll, never by a restarted producer.
#[derive(Default)]
pub(super) struct Snapshots(Mutex<HashMap<String, (tempfile::TempPath, EncodedBlob)>>);

impl Snapshots {
    pub(super) fn put_reader(&self, reader: impl Read) -> Result<String, String> {
        let temporary = tempfile::NamedTempFile::new().map_err(|error| error.to_string())?;
        let prepared = Preparation::new(temporary.path().parent().expect("temporary directory"))
            .map_err(|error| error.to_string())?
            .plain_into_checked(
                temporary.reopen().map_err(|error| error.to_string())?,
                reader,
                3,
                || Ok::<_, hashed_blobs::Error>(()),
            )
            .map_err(|error| error.to_string())?;
        let descriptor = prepared.descriptor();
        let name = descriptor.hash.to_string();
        self.0
            .lock()
            .unwrap()
            .insert(name.clone(), (temporary.into_temp_path(), descriptor));
        Ok(name)
    }

    pub(super) fn place_in_frame(
        &self,
        root: &Path,
        producer: &str,
        frame: &str,
        name: &str,
    ) -> Result<(), Error> {
        let snapshots = self.0.lock().unwrap();
        let (file, descriptor) = snapshots
            .get(name)
            .ok_or_else(|| Error::Local("no snapshot for this material".into()))?;
        frame_bytes::link_encoded(root, producer, frame, descriptor, file)
            .map_err(|error| Error::Local(error.to_string()))
    }
}
impl MaterialSink for Snapshots {
    fn put(&self, bytes: &[u8]) -> Result<String, String> {
        self.put_reader(bytes)
    }
    fn put_file(&self, path: &Path) -> Result<String, String> {
        self.put_reader(std::fs::File::open(path).map_err(|error| error.to_string())?)
    }
}
