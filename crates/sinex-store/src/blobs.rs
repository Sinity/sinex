//! Pending ownership and selected catalog locations for append-only framed bytes.
//!
//! `core.blob_extents` holds each encoded extent descriptor (a chunked blob
//! reads its chunks' descriptors in order, listed in `core.blob_chunks`) and
//! `core.blob_segments` the committed end. Opening reads only the committed
//! boundary; a read resolves its named bytes to immutable handles and never
//! appends. Only admission appends preparations: the writer checks names
//! against the catalog, appends missing bytes, and commits extent rows and the
//! segment boundary in one transaction. Deduplication also checks hashes
//! appended in groups not yet committed. Blob catalog state records whether a
//! name is present, pending removal or removed; a removed name can still be a
//! chunk of a held blob. Extent deletion marks are the only input to a punch
//! (see `reclaim`), which checks pending chunk claims and open backup holds and
//! removes the descriptor after the hole is synced; a fresh claim may reuse
//! intact marked bytes.
//!
//! The owner record `segments/current.owner` holds the database identity
//! (system identifier and database OID) and the end it committed. Opening
//! refuses instead of truncating when the segment is longer than the committed
//! end and the record does not show the extra bytes as this database's own
//! uncommitted append: no record, another database, a later end, an unreadable
//! record, or a pre-record store with a tail. The record is synced, renamed into
//! place and its directory synced before a writer is installed; after each
//! commit that appended bytes the end is overwritten in place and synced before
//! the commit is acknowledged, and a failed sync stops the writer. A producer's
//! `recorded` query waits up to 10 seconds for the record to cover its
//! snapshot's committed end. This relies on `synchronous_commit=on`. The write
//! and sync measured about 0.8 ms per commit on the development NVMe. Every
//! writer holds `segments/current.lock` from this check until it drops.
use crate::Result;
use hashed_blobs::{Extent, Hash, Kind, Preparation, Prepared, SegmentWriter, SyncedGroup};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, RwLock, Weak};
mod compact;
pub use compact::compact_segment;
mod database;
mod located;
pub(crate) use located::decode_extent;
mod reclaim;
mod segments;
#[cfg(any(test, feature = "test-faults"))]
pub use database::commit_pending_extents;
pub(crate) use database::{changed_in_transaction, register};
pub use hashed_blobs::DEFAULT_FRAME as BLOB_FRAME_BYTES;
pub(crate) use located::committed_lengths;
pub use located::{ChunkBytes, Located};
#[cfg(any(test, feature = "test-faults"))]
pub use reclaim::delete_unreferenced_extents;
pub(crate) use reclaim::{finish_deleting_extents, mark_detached_extents};

/// Explicit budgets supplied by an unlocked operation.
#[derive(Clone, Copy, Debug)]
pub struct SealedReadLimits {
    pub frame_bytes: usize,
    pub index_bytes: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verified {
    Intact,
    CiphertextIntact,
    Corrupt(String),
    Missing,
}

/// These store entry points have no caller-supplied cancellation.
fn uncancelled() -> hashed_blobs::Result<()> {
    Ok(())
}

const SEGMENT: &str = "segments/current.hb";
/// Names the database that last committed into the log and the cumulative end it
/// committed. Replaced durably when the writer opens; after each database
/// commit its end is overwritten in place and synced before the commit is
/// acknowledged, so it can lag the database only by commits no producer was
/// told about.
const OWNER: &str = "segments/current.owner";
const WRITER_LOCK: &str = "segments/current.lock";
struct SegmentOwner {
    database: String,
    committed: u64,
    cited: bool,
}
struct PendingChunk {
    hash: Hash,
    held: Option<Located>,
}
/// Only unsynced files can be abandoned. Once sync takes the bytes, segment
/// ownership and the committed boundary govern retry and recovery.
struct Incoming {
    bytes: Prepared,
    // None for bytes held by a producer independently of this capture.
    owner: Option<Weak<Claim>>,
}

struct Claim {
    store: Blobs,
    hash: Hash,
}

impl Drop for Claim {
    fn drop(&mut self) {
        if let Ok(mut state) = self.store.state()
            && let Some(owner) = state
                .prepared
                .get(&self.hash)
                .and_then(|file| file.owner.as_ref())
            && std::ptr::eq(owner.as_ptr(), self)
        {
            state.prepared.remove(&self.hash);
        }
    }
}

/// Keep this capture's incoming files until admission takes them or the
/// capture is abandoned. Independent captures may hold the same file.
pub struct Preparations {
    pub store: Blobs,
    claims: Mutex<Vec<Arc<Claim>>>,
}

impl Preparations {
    pub fn put_prepared(&self, prepared: Prepared) -> Result<String> {
        let mut claims = self.claims.lock().map_err(claim_lock_error)?;
        self.store.register_prepared(prepared, Some(&mut claims))
    }
}

#[derive(Default)]
struct State {
    writer: Option<SegmentWriter>,
    /// Held while `writer` exists; see [`Blobs::lock_writer`].
    writer_lock: Option<std::fs::File>,
    prepared: BTreeMap<Hash, Incoming>,
    /// Only chunk lists not yet recorded by an admission.
    unrecorded_chunk_lists: BTreeMap<Hash, Vec<PendingChunk>>,
    groups: Vec<Arc<SyncedGroup>>,
    /// A later append crossed these synced bytes after their admission
    /// rolled back. Keep the writer's pending claim for a retry, never a
    /// catalog row. Reopening leaves any unclaimed bytes as segment holes.
    crossed: BTreeMap<Hash, Extent>,
    base: u64,
    committed_end: u64,
    /// Whether the database has a recorded segment.
    recorded: bool,
    /// The owner belongs to this database and legacy orphan discovery has
    /// committed. Old writers replace the record without this field.
    cited: bool,
    /// The connected database's identity, read before the first append.
    database: Option<String>,
    initialized: bool,
    punch_incomplete: bool,
}
struct Inner {
    segment_bytes: std::num::NonZeroU64,
    root: PathBuf,
    state: Mutex<State>,
    pending_claims: RwLock<()>,
    /// The end the owner record holds on disk. Its writes are serialized
    /// here, outside `state`, so a sync does not hold up readers.
    owner: Mutex<u64>,
    /// The end the owner record holds synced, published after each sync so
    /// a reader can wait for a commit's record without taking `owner`.
    synced: tokio::sync::watch::Sender<u64>,
    /// Set when the record could not be synced after a commit. The store
    /// then refuses every further commit and acknowledgment until it is
    /// opened again, which replaces the record.
    owner_unsynced: std::sync::atomic::AtomicBool,
}
/// Test fault points in the owner sync that follows a database commit.
#[cfg(any(test, feature = "test-faults"))]
pub mod faults {
    use std::sync::{Condvar, Mutex};
    /// The next owner sync fails.
    pub static FAIL_OWNER_SYNC: std::sync::atomic::AtomicBool =
        std::sync::atomic::AtomicBool::new(false);
    /// The next owner sync waits, after its database commit, until released.
    pub static HOLD_OWNER_SYNC: Hold = Hold {
        stage: Mutex::new(Stage::Idle),
        changed: Condvar::new(),
    };
    #[derive(Clone, Copy, PartialEq)]
    enum Stage {
        Idle,
        Armed,
        Held,
        Released,
    }
    pub struct Hold {
        stage: Mutex<Stage>,
        changed: Condvar,
    }
    impl Hold {
        pub fn arm(&self) {
            *self.stage.lock().unwrap() = Stage::Armed;
        }
        /// Block until an owner sync is held here.
        pub fn wait_held(&self) {
            let stage = self.stage.lock().unwrap();
            drop(
                self.changed
                    .wait_while(stage, |stage| *stage != Stage::Held),
            );
        }
        pub fn release(&self) {
            *self.stage.lock().unwrap() = Stage::Released;
            self.changed.notify_all();
        }
        /// Called from the async writer: on a multi-thread runtime the wait
        /// hands this worker's queued tasks and drivers to another thread.
        pub(super) fn pass(&self) {
            use tokio::runtime::{Handle, RuntimeFlavor};
            if Handle::try_current()
                .is_ok_and(|runtime| runtime.runtime_flavor() == RuntimeFlavor::MultiThread)
            {
                tokio::task::block_in_place(|| self.hold());
            } else {
                self.hold();
            }
        }
        fn hold(&self) {
            let mut stage = self.stage.lock().unwrap();
            if *stage != Stage::Armed {
                return;
            }
            *stage = Stage::Held;
            self.changed.notify_all();
            let mut stage = self
                .changed
                .wait_while(stage, |stage| *stage != Stage::Released)
                .unwrap();
            *stage = Stage::Idle;
        }
    }
}
#[derive(Clone)]
pub struct Blobs(Arc<Inner>);
impl Blobs {
    pub fn root(&self) -> &Path {
        &self.0.root
    }
    pub fn open(root: &Path) -> Result<Self> {
        Self::open_with_segment_bytes(root, std::num::NonZeroU64::MAX)
    }

    /// Rotate before the next independent admission after reaching this many bytes.
    pub fn open_with_segment_bytes(
        root: &Path,
        segment_bytes: std::num::NonZeroU64,
    ) -> Result<Self> {
        std::fs::create_dir_all(root)?;
        Ok(Self(Arc::new(Inner {
            root: root.to_owned(),
            segment_bytes,
            pending_claims: RwLock::new(()),
            owner: Mutex::new(0),
            synced: tokio::sync::watch::Sender::new(0),
            owner_unsynced: Default::default(),
            state: Mutex::new(State {
                initialized: !root.join(SEGMENT).try_exists()? && !root.join(OWNER).try_exists()?,
                ..State::default()
            }),
        })))
    }
    fn state(&self) -> Result<MutexGuard<'_, State>> {
        self.0
            .state
            .lock()
            .map_err(|error| crate::Error::Invalid(format!("blob writer lock poisoned: {error}")))
    }
    /// Whether a commit's owner record could not be synced. A writer that
    /// sees this must stop answering: the commit is in the database but not
    /// protected on disk, and only reopening the store records it again.
    pub fn owner_unsynced(&self) -> bool {
        self.0
            .owner_unsynced
            .load(std::sync::atomic::Ordering::Acquire)
    }
    pub(crate) fn refuse_if_owner_unsynced(&self) -> Result<()> {
        if self.owner_unsynced() {
            return Err(crate::Error::Invalid(format!(
                "{} could not be synced after a commit; restart sinexd to record it again",
                self.root().join(OWNER).display()
            )));
        }
        Ok(())
    }
    fn preparation(&self) -> Result<Preparation> {
        Ok(Preparation::new(self.root().join("incoming"))?)
    }
    pub fn preparations(&self) -> Preparations {
        Preparations {
            store: self.clone(),
            claims: Mutex::default(),
        }
    }

    fn prepare(&self, prepared: Prepared) -> Result<String> {
        self.register_prepared(prepared, None)
    }

    fn register_prepared(
        &self,
        prepared: Prepared,
        claims: Option<&mut Vec<Arc<Claim>>>,
    ) -> Result<String> {
        let hash = prepared.hash();
        let mut state = self.state()?;
        if state.unrecorded_chunk_lists.contains_key(&hash) {
            return Ok(hash.to_string());
        }
        let known = state
            .pending_extent(&hash)
            .map(|extent| (extent.decoded_len, extent.kind))
            .or_else(|| {
                state
                    .prepared
                    .get(&hash)
                    .map(|file| (file.bytes.decoded_len(), file.bytes.kind().clone()))
            });
        if let Some((length, kind)) = known {
            if length != prepared.decoded_len() || &kind != prepared.kind() {
                return Err(crate::Error::Invalid(
                    "repeated blob name has a different length or sealing key reference".into(),
                ));
            }
        } else {
            state.prepared.insert(
                hash,
                Incoming {
                    bytes: prepared,
                    owner: claims.is_some().then(Weak::new),
                },
            );
        }
        if let Some(file) = state.prepared.get_mut(&hash) {
            if let Some(claims) = claims {
                if let Some(owner) = &mut file.owner {
                    // The last holder can be dropping while waiting for this lock.
                    let claim = owner.upgrade().unwrap_or_else(|| {
                        let claim = Arc::new(Claim {
                            store: self.clone(),
                            hash,
                        });
                        *owner = Arc::downgrade(&claim);
                        claim
                    });
                    claims.push(claim);
                }
            } else {
                file.owner = None;
            }
        }
        Ok(hash.to_string())
    }

    /// Prepared external encodings have already passed common identity verification.
    /// The segment append checks encoded bytes again before they can commit.
    pub fn put_prepared(&self, prepared: Prepared) -> Result<String> {
        self.prepare(prepared)
    }
    /// Compression and hashing happen outside the writer lock; admission syncs its named bytes.
    pub fn put(&self, bytes: &[u8]) -> Result<String> {
        self.prepare(self.preparation()?.plain_checked(bytes, 3, uncancelled)?)
    }
    pub fn put_seekable(&self, reader: impl Read + Seek) -> Result<String> {
        self.prepare(self.prepare_seekable(reader)?)
    }
    /// Encode without registering the bytes, so the caller can validate its input.
    pub fn prepare_seekable(&self, reader: impl Read + Seek) -> Result<Prepared> {
        Ok(self.preparation()?.plain_checked(reader, 3, uncancelled)?)
    }
    pub fn put_sealed_reader(
        &self,
        reader: impl Read + Seek,
        key: &sinex_sealing::DataKey,
    ) -> Result<String> {
        self.prepare(self.prepare_sealed_reader(reader, key)?)
    }
    /// Seal without registering the bytes, so the caller can validate its input.
    pub fn prepare_sealed_reader(
        &self,
        reader: impl Read + Seek,
        key: &sinex_sealing::DataKey,
    ) -> Result<Prepared> {
        Ok(self
            .preparation()?
            .sealed_checked(reader, 3, key, uncancelled)?)
    }

    /// Record `name` as the concatenation of `chunks`, each either held
    /// already or supplied prepared. The chunks are read through once, so the
    /// list is recorded only when they hash to `name` and add up to `length`;
    /// prepared chunks are appended with the next group, held ones are not
    /// stored again.
    pub fn put_chunks(
        &self,
        name: &str,
        length: u64,
        chunks: Vec<(String, ChunkBytes)>,
    ) -> Result<String> {
        let hash = parse(name)?;
        if chunks.is_empty() {
            return Err(crate::Error::Invalid(format!(
                "chunked blob {name} names no chunks"
            )));
        }
        // Publish the pending claim under the same lock that protects a punch.
        // A producer holding an older descriptor must still be able to read it.
        let _claims: std::sync::RwLockReadGuard<'_, ()> =
            self.0.pending_claims.read().map_err(claim_lock_error)?;
        self.state()?.require_known_punch()?;
        let mut whole = blake3::Hasher::new();
        let mut total = 0u64;
        let mut order = Vec::with_capacity(chunks.len());
        for (chunk, prepared) in &chunks {
            let chunk_hash = parse(chunk)?;
            let mut reader = match prepared {
                ChunkBytes::Prepared(prepared) => {
                    if prepared.hash() != chunk_hash || prepared.kind() != &Kind::Plain {
                        return Err(crate::Error::Invalid(format!(
                            "prepared chunk is not the plain bytes {chunk}"
                        )));
                    }
                    prepared.reader(None, hashed_blobs::ReadLimits::default())?
                }
                ChunkBytes::Located(located) => {
                    if located.hash != chunk_hash || located.is_sealed() {
                        return Err(crate::Error::Invalid(format!(
                            "located chunk is not the plain bytes {chunk}"
                        )));
                    }
                    self.read_plain(located, None, || Ok(()))?
                }
            };
            total += std::io::copy(&mut reader, &mut whole)?;
            order.push(chunk_hash);
        }
        if Hash(*whole.finalize().as_bytes()) != hash || total != length {
            return Err(crate::Error::Invalid(format!(
                "the chunks of {name} are {total} bytes that are not {name}"
            )));
        }
        let mut pending = Vec::with_capacity(chunks.len());
        for ((_, bytes), hash) in chunks.into_iter().zip(order) {
            let held = match bytes {
                ChunkBytes::Prepared(prepared) => {
                    self.prepare(prepared)?;
                    None
                }
                ChunkBytes::Located(located) => {
                    // A capture can abandon its claim between lookup and
                    // verification. The verified handle still owns these bytes.
                    if let [located::Part::Prepared(value)] = located.values.as_slice() {
                        self.prepare(value.try_clone()?)?;
                        None
                    } else {
                        Some(located)
                    }
                }
            };
            pending.push(PendingChunk { hash, held });
        }
        let mut state = self.state()?;
        if let Some(whole) = state.prepared.get_mut(&hash) {
            whole.owner = None;
        } else if state.pending_extent(&hash).is_none() {
            state.unrecorded_chunk_lists.entry(hash).or_insert(pending);
        }
        Ok(hash.to_string())
    }

    /// Only writer admission appends preparations. Readers retain selected encoded
    /// handles instead, so a point read never changes the segment or its catalog.
    fn sync_pending(&self, parts: &BTreeSet<Hash>, known: &BTreeMap<Hash, Extent>) -> Result<()> {
        let mut state = self.state()?;
        for hash in parts {
            if let (Some(prepared), Some(extent)) = (state.prepared.get(hash), known.get(hash))
                && (prepared.bytes.decoded_len() != extent.decoded_len
                    || prepared.bytes.kind() != &extent.kind)
            {
                return Err(crate::Error::Invalid(
                    "repeated blob name has a different length or sealing key reference".into(),
                ));
            }
        }
        // SQL already owns these immutable bytes. Keep no duplicate preparation.
        for hash in known.keys() {
            state.prepared.remove(hash);
        }
        if !parts.iter().any(|hash| state.prepared.contains_key(hash)) {
            return Ok(());
        }
        self.open_writer(&mut state)?;
        self.rotate_if_full(&mut state)?;
        let prepared: Vec<_> = parts
            .iter()
            .filter_map(|hash| state.prepared.remove(hash))
            .map(|file| Ok(file.bytes))
            .collect();
        let group = state
            .writer
            .as_mut()
            .expect("writer opened")
            .append_group(prepared, |hash| Ok(known.get(hash).cloned()))?
            .wait()?;
        state.groups.push(Arc::new(group));
        Ok(())
    }
    /// Encoded descriptors are published only after bytes have entered the segment.
    pub fn descriptors(&self, located: &Located) -> Result<Vec<Vec<u8>>> {
        located
            .extents()
            .map(|extents| extents.iter().map(Extent::encode).collect())
    }
    fn reader(
        &self,
        located: &Located,
        expected_len: Option<u64>,
        key: Option<&sinex_sealing::DataKey>,
        limits: Option<SealedReadLimits>,
        check: impl FnMut() -> hashed_blobs::Result<()> + Send + 'static,
    ) -> Result<hashed_blobs::BlobReader> {
        let decoded_len = located.decoded_len();
        if expected_len.is_some_and(|length| length != decoded_len) {
            return Err(crate::Error::Invalid(format!(
                "blob {} has a different decoded length",
                located.hash,
            )));
        }
        let limits = limits.unwrap_or(SealedReadLimits {
            frame_bytes: BLOB_FRAME_BYTES,
            index_bytes: usize::try_from(decoded_len.div_ceil(BLOB_FRAME_BYTES as u64).max(1))
                .ok()
                .and_then(|frames| frames.checked_mul(128))
                .and_then(|bytes| bytes.checked_add(65536))
                .ok_or_else(|| {
                    crate::Error::Invalid("blob index budget exceeds address space".into())
                })?,
        });
        Ok(
            hashed_blobs::Reader::new(self.root()).open_parts_checked_with_limits(
                located.parts(),
                key,
                hashed_blobs::ReadLimits {
                    frame_bytes: limits.frame_bytes,
                    index_bytes: limits.index_bytes,
                },
                check,
            )?,
        )
    }
    pub fn read_plain(
        &self,
        located: &Located,
        expected_len: Option<u64>,
        check: impl FnMut() -> hashed_blobs::Result<()> + Send + 'static,
    ) -> Result<hashed_blobs::BlobReader> {
        self.reader(located, expected_len, None, None, check)
    }
    pub fn read_plain_seek(
        &self,
        located: &Located,
        length: u64,
        check: impl FnMut() -> hashed_blobs::Result<()> + Send + 'static,
    ) -> Result<hashed_blobs::BlobReader> {
        self.read_plain(located, Some(length), check)
    }
    pub fn read_sealed(
        &self,
        located: &Located,
        expected_len: Option<u64>,
        key: &sinex_sealing::DataKey,
        limits: SealedReadLimits,
        check: impl FnMut() -> hashed_blobs::Result<()> + Send + 'static,
    ) -> Result<hashed_blobs::BlobReader> {
        self.reader(located, expected_len, Some(key), Some(limits), check)
    }
    /// Read at most this range of the decoded stream. Callers consuming a
    /// complete member must still check for a short read.
    pub fn range_reader(
        &self,
        located: &Located,
        offset: u64,
        len: u64,
    ) -> Result<std::io::Take<hashed_blobs::BlobReader>> {
        let end = offset
            .checked_add(len)
            .filter(|end| *end <= located.decoded_len())
            .ok_or_else(|| crate::Error::Invalid("range lies outside decoded stream".into()))?;
        let mut reader = self.read_plain(located, None, || Ok(()))?;
        reader.seek(SeekFrom::Start(offset))?;
        Ok(reader.take(end - offset))
    }
    pub fn read_range(&self, located: &Located, offset: u64, len: u64) -> Result<Vec<u8>> {
        let mut reader = self.range_reader(located, offset, len)?;
        let mut out = Vec::new();
        let copied = std::io::copy(&mut reader, &mut out)?;
        if copied != len {
            return Err(crate::Error::Invalid(
                "decoded stream ended inside range".into(),
            ));
        }
        Ok(out)
    }
    pub fn read(&self, located: &Located) -> Result<Vec<u8>> {
        Ok(hashed_blobs::Reader::new(self.root()).read_parts(located.parts(), None)?)
    }
    pub fn copy_to(&self, located: &Located, out: &mut impl std::io::Write) -> Result<u64> {
        self.copy_to_checked(located, out, || Ok(()))
    }
    pub fn copy_to_checked(
        &self,
        located: &Located,
        out: &mut impl std::io::Write,
        check: impl FnMut() -> hashed_blobs::Result<()> + Send + 'static,
    ) -> Result<u64> {
        Ok(std::io::copy(
            &mut self.read_plain(located, None, check)?,
            out,
        )?)
    }
    fn open_writer(&self, state: &mut State) -> Result<()> {
        if !state.initialized {
            return Err(crate::Error::Invalid(
                "load the committed segment boundary before appending to an existing store".into(),
            ));
        }
        if state.writer.is_none() {
            // Every Sinex writer of this segment holds this lock from before
            // the length check until it drops the writer, so no append lands
            // between the check and the truncation in `SegmentWriter::open`.
            let lock = self.lock_writer()?;
            self.refuse_foreign_tail(state, &segments::name(state.base), state.committed_end)?;
            self.recover_successor(state)?;
            let position = state.position()?;
            state.cited = !state.recorded
                || self.read_owner().ok().flatten().is_some_and(|owner| {
                    owner.cited
                        && Some(&owner.database) == state.database.as_ref()
                        && owner.committed == position
                });
            let writer = SegmentWriter::open(
                self.root(),
                segments::name(state.base),
                state.committed_end,
                &[],
                0o600,
            )?;
            // A writer is installed only once its owner record is durable.
            self.replace_owner(state)?;
            state.writer = Some(writer);
            state.writer_lock = Some(lock);
        }
        Ok(())
    }

    fn lock_writer(&self) -> Result<std::fs::File> {
        self.create_segments_directory()?;
        let path = self.root().join(WRITER_LOCK);
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&path)?;
        match file.try_lock() {
            Ok(()) => Ok(file),
            Err(std::fs::TryLockError::WouldBlock) => Err(crate::Error::Invalid(format!(
                "another writer holds {}",
                path.display()
            ))),
            Err(std::fs::TryLockError::Error(error)) => Err(error.into()),
        }
    }

    /// Only the daemon owns segments, even when producers share incoming files.
    /// Sync the new directory into the store root before creating the writer.
    fn create_segments_directory(&self) -> Result<()> {
        use std::os::unix::fs::DirBuilderExt;
        let path = self.root().join("segments");
        match std::fs::DirBuilder::new().mode(0o700).create(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => return Ok(()),
            Err(error) => return Err(error.into()),
        }
        let directory = std::fs::File::open(&path)?;
        directory.sync_all()?;
        std::fs::File::open(self.root())?.sync_all()?;
        Ok(())
    }

    /// Opening the writer cuts the segment back to the committed end. Allow
    /// that only for a tail this database appended and never committed: the
    /// owner record must name this database and no end beyond the one it records.
    fn refuse_foreign_tail(&self, state: &State, path: &str, committed: u64) -> Result<()> {
        let segment = self.root().join(path);
        let length = match std::fs::metadata(&segment) {
            Ok(metadata) => metadata.len(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        if length <= committed {
            return Ok(());
        }
        let refuse = |reason| {
            Err(crate::Error::SegmentAhead {
                segment: segment.clone(),
                length,
                committed,
                reason,
            })
        };
        let Ok(owner) = self.read_owner() else {
            return refuse("its owner record cannot be read");
        };
        let Some(owner) = owner else {
            return refuse(if state.recorded {
                "no owner record names which database wrote the segment"
            } else {
                "the database records no segment at all"
            });
        };
        if state.database.as_deref() != Some(owner.database.as_str()) {
            return refuse("the segment was last committed by a different database");
        }
        if owner.committed > state.position()? {
            return refuse(
                "this database committed further before, so it is older than the segment",
            );
        }
        Ok(())
    }

    fn read_owner(&self) -> Result<Option<SegmentOwner>> {
        let text = match std::fs::read_to_string(self.root().join(OWNER)) {
            Ok(text) => text,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let mut database = None;
        let mut committed = None;
        for line in text.lines() {
            match line.split_once(' ') {
                Some(("database", value)) => database = Some(value.to_owned()),
                Some(("committed", value)) => committed = value.parse().ok(),
                _ => {}
            }
        }
        match (database, committed) {
            (Some(database), Some(committed)) => Ok(Some(SegmentOwner {
                database,
                committed,
                cited: text.lines().any(|line| line == "citations 1"),
            })),
            _ => Err(crate::Error::Invalid(format!(
                "{} is not a segment owner record",
                self.root().join(OWNER).display()
            ))),
        }
    }

    /// The owner record's text. The end has a fixed width so that an
    /// in-place overwrite replaces it exactly.
    fn owner_text(database: &str, committed: u64) -> String {
        format!("database {database}\ncommitted {committed:020}\n")
    }

    /// Replace the owner record with the database and end this writer now
    /// holds: synced, renamed into place and its directory synced.
    fn replace_owner(&self, state: &State) -> Result<()> {
        let Some(database) = &state.database else {
            return Ok(());
        };
        let path = self.root().join(OWNER);
        let partial = path.with_extension("owner.partial");
        let mut file = std::fs::File::create(&partial)?;
        std::io::Write::write_all(
            &mut file,
            Self::owner_text(database, state.position()?).as_bytes(),
        )?;
        // advance_owner overwrites only the fixed-width prefix. A failed
        // migration or an older writer leaves no proof for the next opener.
        if state.cited {
            std::io::Write::write_all(&mut file, b"citations 1\n")?;
        }
        file.sync_all()?;
        std::fs::rename(&partial, &path)?;
        std::fs::File::open(path.parent().expect("owner parent"))?.sync_all()?;
        *self.owner()? = state.position()?;
        self.0.synced.send_replace(state.position()?);
        Ok(())
    }

    fn owner(&self) -> Result<MutexGuard<'_, u64>> {
        self.0
            .owner
            .lock()
            .map_err(|error| crate::Error::Invalid(format!("owner record lock poisoned: {error}")))
    }

    /// Overwrite the record's end after a database commit and sync it before
    /// the commit is acknowledged. Called without the state lock; the owner
    /// lock keeps writes in order and skips an end already on disk. The file
    /// is not replaced, so its directory needs no sync. A failure sticks: see
    /// [`Self::owner_unsynced`].
    pub(crate) fn advance_owner(&self, database: &str, end: u64) -> Result<()> {
        let mut written = self.owner()?;
        self.refuse_if_owner_unsynced()?;
        if end <= *written {
            return Ok(());
        }
        let path = self.root().join(OWNER);
        let synced = (|| -> Result<()> {
            #[cfg(any(test, feature = "test-faults"))]
            faults::HOLD_OWNER_SYNC.pass();
            #[cfg(any(test, feature = "test-faults"))]
            if faults::FAIL_OWNER_SYNC.swap(false, std::sync::atomic::Ordering::AcqRel) {
                return Err(crate::Error::Invalid("injected owner sync failure".into()));
            }
            // Never recreated here: a missing record means something removed
            // it while this writer held the segment.
            let file = match std::fs::OpenOptions::new().write(true).open(&path) {
                Ok(file) => file,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    return Err(crate::Error::Invalid(format!(
                        "{} was removed while sinexd was writing the segment",
                        path.display()
                    )));
                }
                Err(error) => return Err(error.into()),
            };
            std::os::unix::fs::FileExt::write_all_at(
                &file,
                Self::owner_text(database, end).as_bytes(),
                0,
            )?;
            file.sync_data()?;
            Ok(())
        })();
        match synced {
            Ok(()) => {
                *written = end;
                self.0.synced.send_replace(end);
                Ok(())
            }
            Err(error) => {
                self.0
                    .owner_unsynced
                    .store(true, std::sync::atomic::Ordering::Release);
                // Wake readers waiting for this end; they refuse instead.
                self.0.synced.send_modify(|_| {});
                Err(crate::Error::Invalid(format!(
                    "the commit is in the database, but its segment owner record was not \
                     synced ({error}); this store refuses further commits until sinexd \
                     restarts and records it again"
                )))
            }
        }
    }

    pub fn verify(&self, located: &Located) -> Result<Verified> {
        if !located.present(self.root())? {
            return Ok(Verified::Missing);
        }
        let mismatches = hashed_blobs::Reader::new(self.root())
            .scan_parts_checked(located.parts(), || Ok(()))?;
        Ok(if let Some(mismatch) = mismatches.first() {
            Verified::Corrupt(mismatch.error.clone())
        } else if located.is_sealed() {
            Verified::CiphertextIntact
        } else {
            Verified::Intact
        })
    }
}
impl State {
    fn require_known_punch(&self) -> Result<()> {
        if self.punch_incomplete {
            return Err(crate::Error::Invalid(
                "extent punch outcome needs recovery at store open".into(),
            ));
        }
        Ok(())
    }

    fn pending_extent(&self, hash: &Hash) -> Option<Extent> {
        self.writer
            .as_ref()
            .and_then(|writer| writer.uncommitted(hash))
            .or_else(|| self.crossed.get(hash).cloned())
    }
    fn pending_stored(&self, hashes: &BTreeSet<Hash>) -> BTreeMap<Hash, Extent> {
        let mut found: BTreeMap<_, _> = hashes
            .iter()
            .filter_map(|hash| self.pending_extent(hash).map(|extent| (*hash, extent)))
            .collect();
        for located in self
            .unrecorded_chunk_lists
            .values()
            .flatten()
            .filter_map(|chunk| chunk.held.as_ref())
        {
            for part in &located.values {
                if let located::Part::Stored(extent) = part
                    && hashes.contains(&extent.hash)
                {
                    found.entry(extent.hash).or_insert_with(|| extent.clone());
                }
            }
        }
        found
    }
}

fn claim_lock_error<T>(error: std::sync::PoisonError<T>) -> crate::Error {
    crate::Error::Invalid(format!("pending chunk claim lock: {error}"))
}

pub(crate) fn parse(name: &str) -> Result<Hash> {
    let invalid =
        || crate::Error::Invalid("invalid blob name, expected blake3: and 64 hex digits".into());
    let hex = name.strip_prefix("blake3:").ok_or_else(invalid)?;
    if hex.len() != 64 || !hex.is_ascii() {
        return Err(invalid());
    }
    let mut raw = [0; 32];
    for (i, byte) in raw.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).map_err(|error| {
            crate::Error::Invalid(format!("invalid blob name at byte {i}: {error}"))
        })?;
    }
    Ok(Hash(raw))
}
#[cfg(test)]
mod tests;
