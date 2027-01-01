//! Drivers: each obtains bytes for one input shape and frames them, written
//! once and shared by every source of that shape.
//!
//! A driver's poll returns [`Acquired`]: the observation, the new material's
//! bytes and framed records, and how to compute the cursor after any record.
//! [`batches`] turns that into admission batches through a source's drain.
use crate::{DrainInput, Limits, Source};
use serde_json::Value;
use sinex_model::json::JsonExt;
use sinex_model::{
    Batch, BatchKind, InputRef, MaterialId, MaterialRef, ObservationFacts, ReadingOrder,
    RevisionChange, RunId, SourceProgress,
};

pub mod api_cursor;
pub mod append_file;
pub mod dir_snapshot;
pub mod export_archive;
pub mod held;
pub mod live_stream;
pub mod media;
pub mod pcapng;
pub mod producer;
pub mod segments;
pub mod spool_health;
#[cfg(feature = "sqlite")]
pub mod sqlite_rows;

/// Where drivers put a material's bytes: the content store. Implemented by the
/// daemon over `sinex-store`'s `Blobs`, so this crate does no database IO.
pub trait MaterialSink: Send + Sync {
    /// Store `bytes` and return their name, `blake3:<hex>`.
    fn put(&self, bytes: &[u8]) -> Result<String, String>;

    /// Store a file's bytes without holding the complete file in memory.
    fn put_file(&self, path: &std::path::Path) -> Result<String, String>;
}

#[derive(Debug, thiserror::Error)]
pub enum DriverError {
    #[error("capture was cancelled")]
    Cancelled,
    #[error("material: {0}")]
    InvalidMaterial(String),
    /// A file or stream the driver reads failed, keeping the error's kind, so
    /// a vanished input reaches its caller as not found.
    #[error("{}{source}", path.as_ref().map(|path| format!("{}: ", path.display())).unwrap_or_default())]
    Io {
        path: Option<std::path::PathBuf>,
        #[source]
        source: std::io::Error,
    },
    /// The input could not be read for a reason other than a file error: a
    /// service's answer it cannot use, a database file it cannot query.
    #[error("{0}")]
    Read(String),
    /// A fixed description for unclassified status. The detail can contain
    /// private paths, URLs or response text and belongs only to the caller.
    #[error("{stage}: {detail}")]
    ReadAt {
        stage: &'static str,
        cause: Option<&'static str>,
        detail: String,
    },
    #[error("stored cursor does not decode: {0}")]
    Cursor(String),
    #[error("content store: {0}")]
    Store(String),
    #[error("parser carry: {0}")]
    Carry(String),
}

impl From<std::io::Error> for DriverError {
    fn from(source: std::io::Error) -> Self {
        Self::Io { path: None, source }
    }
}

impl DriverError {
    /// Label a plain read error without erasing a more specific cause.
    pub fn at_stage(self, stage: &'static str) -> Self {
        match self {
            Self::Read(detail) => Self::ReadAt {
                stage,
                cause: None,
                detail,
            },
            other => other,
        }
    }

    /// A file error at `path`.
    pub fn file(path: impl AsRef<std::path::Path>, source: std::io::Error) -> Self {
        Self::Io {
            path: Some(path.as_ref().to_owned()),
            source,
        }
    }

    /// The kind of the file error underneath, if this is one.
    pub fn io_kind(&self) -> Option<std::io::ErrorKind> {
        match self {
            Self::Io { source, .. } => Some(source.kind()),
            _ => None,
        }
    }
}

fn decode_cursor<T: serde::de::DeserializeOwned + Default>(
    cursor: &Value,
) -> Result<T, DriverError> {
    if cursor.is_null() {
        Ok(T::default())
    } else {
        serde_json::from_value(cursor.clone()).map_err(|e| DriverError::Cursor(e.to_string()))
    }
}

/// What one poll of an input produced.
#[derive(Clone)]
pub struct Acquired {
    /// Reader cache committed with this poll, including a poll with no new material.
    pub memory: Option<sinex_model::ReaderMemory>,
    pub input: InputRef,
    pub observation: ObservationFacts,
    pub revision: RevisionChange,
    /// The new material, if the poll found new complete records.
    pub material: Option<NewMaterial>,
    /// The cursor when no material was produced (an unchanged look, or only a
    /// partial record so far).
    pub cursor_without_material: Value,
}

impl Acquired {
    fn without_material(input: InputRef, observation: ObservationFacts, cursor: Value) -> Self {
        Self {
            memory: None,
            input,
            observation,
            revision: RevisionChange::Same,
            material: None,
            cursor_without_material: cursor,
        }
    }

    fn unavailable(clock: crate::Clock, input: InputRef, cursor: &Value, reason: String) -> Self {
        Self::without_material(
            input,
            ObservationFacts {
                unavailable: Some(reason),
                observed_at: Some(clock()),
                ..Default::default()
            },
            cursor.clone(),
        )
    }

    /// Whether this acquisition starts the binding over from a new copy of
    /// its whole input, so the parser's carried state is dropped.
    pub fn starts_over(&self) -> Result<bool, DriverError> {
        Ok(self
            .material
            .as_ref()
            .is_some_and(|m| m.manifest.role == sinex_model::MaterialRole::OriginalArchive))
    }
}

/// Bytes already stored, apart from the current decoded records.
#[derive(Clone)]
pub enum StoredBytes {
    /// The framed bytes, in an unnamed temporary file. The
    /// decoded record body is read from this file, not `NewMaterial::bytes`.
    FramedFile(std::sync::Arc<std::fs::File>),
    /// Owned decoded bytes kept across retries without copying the body.
    FramedMemory(std::sync::Arc<Vec<u8>>),
    Blob {
        name: String,
        length: u64,
        /// Decoded records reopened from the content store, when they are the stored body.
        records: Option<std::sync::Arc<dyn crate::drain::RecordRead>>,
    },
}

impl std::fmt::Debug for StoredBytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::FramedFile(file) => f.debug_tuple("FramedFile").field(file).finish(),
            Self::FramedMemory(bytes) => f
                .debug_struct("FramedMemory")
                .field("length", &bytes.len())
                .finish(),
            Self::Blob { name, length, .. } => f
                .debug_struct("Blob")
                .field("name", name)
                .field("length", length)
                .finish(),
        }
    }
}

#[derive(Clone)]
pub struct NewMaterial {
    pub id: MaterialId,
    /// In-memory decoded record bytes. `FramedFile` supplies these ranges
    /// from its owned file instead; its `bytes` vector stays empty.
    pub bytes: Vec<u8>,
    /// Where the stored bytes are. `Blob` may hold an original export while
    /// `bytes` holds its decoded stream. `FramedFile` supplies both the stored
    /// body and the record ranges, without a second in-memory copy.
    pub stored: Option<StoredBytes>,
    pub records: Vec<(usize, usize)>,
    pub part_index: u32,
    pub previous_part: Option<MaterialId>,
    pub manifest: sinex_model::Manifest,
    /// Which of two readings is newer, by the record's offset.
    pub reading_order: std::sync::Arc<dyn Fn(usize) -> ReadingOrder + Send + Sync>,
    /// The cursor after this record. Failures reading the stored bytes refuse the
    /// batch before its progress or readings become visible.
    pub cursor_at: std::sync::Arc<dyn Fn(usize) -> Result<Value, DriverError> + Send + Sync>,
    /// A rewrite aligned against the previous revision: `records` holds only
    /// the records not read before. Its records are admitted as one batch, so
    /// the cursor never stops inside it (a resumed read would take the
    /// records skipped as already read for new ones).
    pub aligned: bool,
    /// Records the previous revision held that a rewrite dropped, by where
    /// they were read: each becomes a removed-at-source reading.
    pub removed: Vec<sinex_model::RecordLocation>,
    /// Files the material's events own (a library file's bytes), stored with
    /// the material.
    pub owned_files: Vec<OwnedFile>,
}

/// A file to store as the blob `blob`: its bytes as the reader hashed them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnedFile {
    pub inputs: crate::input::InputAccess,
    pub path: std::path::PathBuf,
    pub blob: String,
}

/// Parts after which a reader saves its memory even if little changed, so a
/// restart reads at most this many parts.
pub const PARTS_BETWEEN_MEMORY: u32 = 1000;

/// Whether a reader saves its memory at the end of part `part_index`. It
/// saves at its first part, once the entries stored since the last save
/// reach a quarter of what it remembers, and at least every
/// [`PARTS_BETWEEN_MEMORY`] parts. Writing the memory then costs at most four
/// times the entries changed, or one memory per thousand parts.
pub fn memory_due(part_index: u32, saved_at: Option<u32>, changed: u64, remembered: u64) -> bool {
    match saved_at {
        None => true,
        Some(saved) => {
            part_index.saturating_sub(saved) >= PARTS_BETWEEN_MEMORY
                || changed.saturating_mul(4) >= remembered
        }
    }
}

impl NewMaterial {
    fn decoded_len(&self, stored_len: u64) -> usize {
        match &self.stored {
            Some(
                StoredBytes::FramedFile(_)
                | StoredBytes::FramedMemory(_)
                | StoredBytes::Blob {
                    records: Some(_), ..
                },
            ) => stored_len as usize,
            _ => self.bytes.len(),
        }
    }

    pub fn record_bytes(&self) -> crate::drain::RecordBytes<'_> {
        match &self.stored {
            Some(StoredBytes::FramedFile(file)) => crate::drain::RecordBytes::File(file),
            Some(StoredBytes::FramedMemory(bytes)) => bytes.as_slice().into(),
            Some(StoredBytes::Blob {
                records: Some(bytes),
                ..
            }) => crate::drain::RecordBytes::Reader(bytes.as_ref()),
            _ => self.bytes.as_slice().into(),
        }
    }
}

/// Turn one poll into admission batches. The material's bytes go to the
/// content store first; the first batch registers the material, and every
/// batch carries the cursor and carry after its last record, so a crash
/// between batches resumes exactly. Collects [`Prepared::batches`]; a caller
/// that submits as it goes uses [`prepare`] and the iterator, so memory holds
/// one batch rather than a whole material's events.
pub fn batches(
    source: &dyn Source,
    binding: &str,
    run: RunId,
    acquired: Acquired,
    carry: Value,
    sink: &dyn MaterialSink,
    limits: Limits,
) -> Result<Vec<Batch>, DriverError> {
    let prepared = prepare(source, binding, run, acquired, carry, sink, limits)?;
    prepared.batches()?.collect()
}

/// One poll with its material stored, ready to be drained into batches.
pub struct Prepared<'s> {
    memory: Option<sinex_model::ReaderMemory>,
    source: &'s dyn Source,
    binding: String,
    host: Option<String>,
    run: RunId,
    input: InputRef,
    observation: ObservationFacts,
    revision: RevisionChange,
    cursor_without_material: Value,
    carry: Value,
    limits: Limits,
    material: Option<(NewMaterial, MaterialRef)>,
}

/// Store the poll's material (if any) and return it ready to drain.
pub fn prepare<'s>(
    source: &'s dyn Source,
    binding: &str,
    run: RunId,
    acquired: Acquired,
    carry: Value,
    sink: &dyn MaterialSink,
    limits: Limits,
) -> Result<Prepared<'s>, DriverError> {
    let spec = source.spec();
    let carry = if acquired.starts_over()? {
        Value::Null
    } else {
        carry
    };
    let material = match acquired.material {
        None => None,
        Some(m) => {
            let (blob, length) = match &m.stored {
                Some(StoredBytes::FramedFile(file)) => {
                    use std::os::fd::AsRawFd;
                    let length = file.metadata()?.len();
                    // Linux exposes the live unnamed file without giving it a crash-leaking
                    // directory entry. The Arc keeps it open through storage and draining.
                    let path =
                        std::path::PathBuf::from(format!("/proc/self/fd/{}", file.as_raw_fd()));
                    (sink.put_file(&path).map_err(DriverError::Store)?, length)
                }
                Some(StoredBytes::FramedMemory(bytes)) => (
                    sink.put(bytes).map_err(DriverError::Store)?,
                    bytes.len() as u64,
                ),
                Some(StoredBytes::Blob { name, length, .. }) => (name.clone(), *length),
                None => (
                    sink.put(&m.bytes).map_err(DriverError::Store)?,
                    m.bytes.len() as u64,
                ),
            };
            for owned in &m.owned_files {
                use std::os::fd::AsRawFd;
                let file = owned
                    .inputs
                    .open(&owned.path)
                    .map_err(|error| DriverError::file(&owned.path, error))?;
                let path = std::path::PathBuf::from(format!("/proc/self/fd/{}", file.as_raw_fd()));
                let name = sink.put_file(&path).map_err(DriverError::Store)?;
                if name != owned.blob {
                    return Err(DriverError::InvalidMaterial(format!(
                        "{} changed while it was read; read it again",
                        owned.path.display()
                    )));
                }
            }
            let reference = MaterialRef {
                id: m.id,
                input: None,
                blob,
                length,
                part_index: m.part_index,
                previous_part: m.previous_part,
                parser: spec.parser.to_owned(),
                parser_version: spec.parser_version,
                manifest: m.manifest.clone(),
            };
            Some((m, reference))
        }
    };
    Ok(Prepared {
        memory: acquired.memory,
        source,
        binding: binding.to_owned(),
        host: None,
        run,
        input: acquired.input,
        observation: acquired.observation,
        revision: acquired.revision,
        cursor_without_material: acquired.cursor_without_material,
        carry,
        limits,
        material,
    })
}

impl Prepared<'_> {
    /// Set the progress host the daemon vouches for, kept apart from the host the input names.
    pub fn with_host(mut self, host: Option<String>) -> Self {
        self.host = host;
        self
    }

    /// The decoded record body length, if the poll produced a material.
    pub fn material_len(&self) -> Option<usize> {
        self.material
            .as_ref()
            .map(|(material, reference)| material.decoded_len(reference.length))
    }

    fn progress(
        &self,
        material: Option<MaterialRef>,
        cursor: Value,
        carry: Value,
        observation: ObservationFacts,
        revision: RevisionChange,
        memory: Option<sinex_model::ReaderMemory>,
    ) -> BatchKind {
        BatchKind::Source(Box::new(SourceProgress {
            source: Some(sinex_model::SourceRef {
                name: self.source.spec().name.to_owned(),
                version: self.source.spec().parser_version,
            }),
            host: self.host.clone(),
            data_keys: Vec::new(),
            binding: self.binding.clone(),
            input: self.input.clone(),
            observation,
            revision,
            material,
            cursor,
            carry,
            memory,
        }))
    }

    /// The admission batches, produced one at a time as they are taken.
    pub fn batches(
        &self,
    ) -> Result<Box<dyn Iterator<Item = Result<Batch, DriverError>> + Send + '_>, DriverError> {
        let Some((m, material)) = &self.material else {
            let batch = Batch {
                run: self.run,
                kind: self.progress(
                    None,
                    self.cursor_without_material.clone(),
                    self.carry.clone(),
                    self.observation.clone(),
                    self.revision,
                    self.memory.clone(),
                ),
                records: vec![],
                archive: vec![],
            };
            return Ok(Box::new(std::iter::once(Ok(batch))));
        };
        let spec = self.source.spec();
        let limits = if m.aligned {
            Limits {
                max_events: usize::MAX,
                max_bytes: usize::MAX,
            }
        } else {
            self.limits
        };
        let mut chunks = self
            .source
            .drainer(DrainInput {
                source: spec.name,
                class: spec.class,
                material: m.id,
                bytes: m.record_bytes(),
                records: &m.records,
                carry: self.carry.clone(),
                reading_order: &*m.reading_order,
                limits,
                manifest: &m.manifest,
            })
            .map_err(|e| DriverError::Carry(e.0))?;
        // Only the last chunk ends at the last record's end. Told this way,
        // not by peeking, so the next chunk is not built before this one is
        // taken.
        let last_end = m.records.last().map_or(0, |r| r.1);
        let mut first = true;
        let mut failed = false;
        Ok(Box::new(std::iter::from_fn(move || {
            if failed {
                return None;
            }
            let chunk = match chunks.next()? {
                Ok(chunk) => chunk,
                Err(error) => {
                    failed = true;
                    return Some(Err(DriverError::Read(error.to_string())));
                }
            };
            // After the last chunk the whole material is read, records
            // skipped as already read included.
            let full = m.decoded_len(material.length);
            let end = if chunk.end >= last_end {
                full
            } else {
                chunk.end
            };
            let memory = self.memory.as_ref().filter(|_| end == full).cloned();
            let (observation, revision) = if first {
                (self.observation.clone(), self.revision)
            } else {
                (
                    ObservationFacts {
                        changed: false,
                        ..self.observation.clone()
                    },
                    RevisionChange::Same,
                )
            };
            let cursor = match (m.cursor_at)(end) {
                Ok(cursor) => cursor,
                Err(error) => {
                    failed = true;
                    return Some(Err(error));
                }
            };
            let batch = Batch {
                run: self.run,
                kind: self.progress(
                    first.then(|| material.clone()),
                    cursor,
                    chunk.carry,
                    observation,
                    revision,
                    memory,
                ),
                records: chunk.outcomes,
                archive: if first && !m.removed.is_empty() {
                    vec![sinex_model::ArchiveRequest::RemovedAtSource {
                        locations: m.removed.clone(),
                    }]
                } else {
                    vec![]
                },
            };
            first = false;
            Some(Ok(batch))
        })))
    }
}

/// Which of two readings of a record is newer, as the material's manifest
/// records it: a database snapshot's base order plus the row's position in it
/// (`order_base`), the time a snapshot was read (`read_at_ns`), or the
/// record's byte offset in its file (`file_offset` plus the record_offset). The
/// driver and a replay both compute it here, so a replayed reading keeps the
/// order of the reading it replaces.
pub fn reading_order(
    manifest: &sinex_model::Manifest,
) -> std::sync::Arc<dyn Fn(usize) -> ReadingOrder + Send + Sync> {
    if let Some(base) = manifest.order_base {
        return std::sync::Arc::new(move |record_offset| {
            ReadingOrder(base.saturating_add(record_offset as i64))
        });
    }
    if let Some(at) = manifest.read_at_ns {
        return std::sync::Arc::new(move |_| ReadingOrder(at));
    }
    let offset = manifest.file_offset.unwrap_or(0);
    std::sync::Arc::new(move |record_offset| {
        ReadingOrder(offset.saturating_add(record_offset as u64) as i64)
    })
}

/// Listed ranges select the fresh records of an aligned rewrite. A source
/// may subdivide them, but never read across their boundaries or fill gaps.
pub fn stored_records_from(
    manifest: &sinex_model::Manifest,
    reader: &mut dyn std::io::Read,
    framer: crate::Framer,
) -> std::io::Result<Vec<(usize, usize)>> {
    match &manifest.records {
        Some(listed) if framer.within_records => {
            let mut frames = framer.ranges(reader)?.into_iter().peekable();
            let mut records = Vec::new();
            let mut through = 0;
            for &(start, end) in listed {
                if start < through || end <= start {
                    return Err(std::io::Error::other("invalid listed record ranges"));
                }
                through = end;
                while frames.next_if(|&(_, e)| e <= start).is_some() {}
                let before = records.len();
                while let Some((s, e)) = frames.next_if(|&(s, _)| s < end) {
                    if s < start || e > end {
                        return Err(std::io::Error::other("listed range cuts a record"));
                    }
                    records.push((s, e));
                }
                if records.len() == before {
                    return Err(std::io::Error::other("listed range has no complete record"));
                }
            }
            Ok(records)
        }
        Some(listed) => Ok(listed.clone()),
        None => framer.ranges(reader),
    }
}

/// The records framing finds in stored bytes, read in order without holding
/// them all in memory.
pub fn record_ranges(
    bytes: &dyn crate::drain::RecordRead,
    framer: crate::Framer,
) -> std::io::Result<Vec<(usize, usize)>> {
    framer.ranges(&mut Sequential { bytes, at: 0 })
}

pub(crate) fn tail_ranges<T, E: From<std::io::Error>>(
    bytes: &dyn crate::drain::RecordRead,
    framer: crate::Framer,
    admitted: u64,
    select: impl FnMut((usize, usize)) -> Result<Option<T>, E>,
) -> Result<(Vec<T>, bool), E> {
    framer.tail_with(
        &mut std::io::Read::take(Sequential { bytes, at: 0 }, admitted),
        append_file::TailBounds::default(),
        select,
    )
}

struct Sequential<'a> {
    bytes: &'a dyn crate::drain::RecordRead,
    at: u64,
}
impl std::io::Read for Sequential<'_> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let left = self.bytes.length().saturating_sub(self.at);
        let n = usize::try_from(left).unwrap_or(usize::MAX).min(out.len());
        self.bytes.read_exact_at(self.at, &mut out[..n])?;
        self.at += n as u64;
        Ok(n)
    }
}

/// The material a committed cursor names and how much of it was admitted, for
/// drivers whose cursors carry `material` and `through`.
pub fn cursor_material(cursor: &Value) -> Option<(MaterialId, Option<u64>)> {
    let material = cursor
        .str("material")
        .and_then(|s| s.parse::<uuid::Uuid>().ok())
        .map(MaterialId)?;
    Some((material, cursor.u64("through")))
}

/// When the committed cursor stopped inside the part before a new one, record
/// in the new part's manifest how much of that part was admitted
/// (`previous_through`). The rest was read again into the new part, so a
/// replay reads the earlier part only that far.
pub fn note_previous_through(cursor: &Value, acquired: &mut Acquired) {
    let Some(material) = acquired.material.as_mut() else {
        return;
    };
    if let Some((previous, Some(through))) = cursor_material(cursor)
        && material.previous_part == Some(previous)
    {
        material.manifest.previous_through = Some(through);
    }
}

/// Identity and file times for a comparison that makes no acquisition.
pub fn file_revision(path: &std::path::Path) -> std::io::Result<ObservationFacts> {
    let metadata = std::fs::metadata(path)?;
    let file_system = rustix::fs::statvfs(path)?.f_fsid;
    Ok(facts(&metadata, file_system))
}

/// File facts for an observation of an already open input.
pub fn file_facts_of(
    clock: crate::Clock,
    file: &std::fs::File,
) -> std::io::Result<ObservationFacts> {
    let mut revision = file_revision_of(file)?;
    revision.observed_at = Some(clock());
    Ok(revision)
}

/// Identity and file times for a comparison that makes no acquisition.
pub fn file_revision_of(file: &std::fs::File) -> std::io::Result<ObservationFacts> {
    let metadata = file.metadata()?;
    let file_system = rustix::fs::fstatvfs(file)?.f_fsid;
    Ok(facts(&metadata, file_system))
}

/// The stable identity of the file system holding a file: its `f_fsid`.
/// `st_dev` cannot serve, because btrfs assigns it anew on each mount, so
/// it changes across reboots for the same file. A file system reporting no
/// `f_fsid` (zero) is named by `st_dev`, which is the best it offers.
pub fn file_system_id(st_dev: u64, f_fsid: u64) -> u64 {
    if f_fsid == 0 { st_dev } else { f_fsid }
}

fn facts(m: &std::fs::Metadata, f_fsid: u64) -> ObservationFacts {
    use std::os::unix::fs::MetadataExt;
    ObservationFacts {
        observed_at: None,
        size: Some(m.len()),
        mtime_ns: Some(i128::from(m.mtime()) * 1_000_000_000 + i128::from(m.mtime_nsec())),
        ctime_ns: Some(i128::from(m.ctime()) * 1_000_000_000 + i128::from(m.ctime_nsec())),
        inode: Some(m.ino()),
        device: Some(file_system_id(m.dev(), f_fsid)),
        changed: true,
        unavailable: None,
    }
}

/// Whether two observations describe the same file revision.
pub fn same_file(a: &ObservationFacts, b: &ObservationFacts) -> bool {
    a.size == b.size
        && a.mtime_ns == b.mtime_ns
        && a.ctime_ns == b.ctime_ns
        && a.inode == b.inode
        && a.device == b.device
}

#[cfg(test)]
mod tests;
