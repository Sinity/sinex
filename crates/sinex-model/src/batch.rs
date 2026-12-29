//! What producers hand the writer. A source batch carries its new cursor and
//! carried parser state, so events and progress commit in one transaction: a
//! cursor advances only when what it covers is stored.
use crate::{Event, InputId, MaterialId, OperationId, RecordLocation, RunId, Timestamp};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// An immutable registered source declaration, independent of its transport host.
#[derive(
    schemars::JsonSchema, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(deny_unknown_fields)]
pub struct SourceRef {
    pub name: String,
    pub version: u32,
}

#[derive(Clone, Debug)]
pub struct Batch {
    pub run: RunId,
    pub kind: BatchKind,
    pub records: Vec<RecordOutcome>,
    pub archive: Vec<ArchiveRequest>,
}

impl Batch {
    pub fn events(&self) -> impl Iterator<Item = &Event> {
        self.records.iter().flat_map(|r| match r {
            RecordOutcome::Events { events, .. } => events.as_slice(),
            RecordOutcome::Failure { .. } => &[],
        })
    }

    pub fn event_count(&self) -> usize {
        self.events().count()
    }

    /// The content-store names of the bytes this batch registers: its
    /// material and the stored bytes its events cite. The writer admits the
    /// batch only while every one of them is in the content store.
    pub fn stored_bytes(&self) -> impl Iterator<Item = &str> {
        let progress = match &self.kind {
            BatchKind::Source(progress) => Some(progress.as_ref()),
            BatchKind::Ingress(frame) => frame.material.as_ref(),
            _ => None,
        };
        progress
            .and_then(|p| p.material.as_ref())
            .map(|m| m.blob.as_str())
            .into_iter()
            .chain(
                self.events()
                    .flat_map(|e| e.owned_blobs.iter().map(|c| c.blob.as_str())),
            )
    }
}

#[derive(Clone, Debug)]
pub enum BatchKind {
    Source(Box<SourceProgress>),
    Derived {
        derivation: String,
        scope: Value,
    },
    Api {
        actor: String,
    },
    /// One frame from an outside producer over the NATS ingress. Admission
    /// records the frame and its outcome in the same transaction as its events,
    /// which is the producer's persisted acknowledgment.
    Ingress(Box<IngressFrame>),
    /// One prepared chunk of an accepted producer replay. The enclosing
    /// transaction owns its receipt, rather than this batch owning a frame.
    ProducerReplay(Box<ProducerReplayReadings>),
    /// New readings of stored materials, from a replay; the material is
    /// already registered, so there is no source progress.
    Replay {
        operation: OperationId,
        source: Option<SourceRef>,
        host: Option<String>,
    },
}

#[derive(Clone, Debug)]
pub struct ProducerReplayReadings {
    pub producer: String,
    pub family: String,
    pub source: SourceRef,
    pub host: Option<String>,
    pub assign_orders: Vec<crate::EventId>,
}

/// Identity of the decoded frame, whether sent directly or in chunks.
/// Older outcomes may lack the length or both fields.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrameBody {
    #[serde(rename = "content_hash")]
    pub hash: Option<String>,
    #[serde(rename = "content_length", skip_serializing_if = "Option::is_none")]
    pub length: Option<u64>,
}

impl FrameBody {
    /// A retry must agree on every recorded fact. No length can be
    /// recovered from an older digest after the transport bytes are gone.
    pub fn conflicts_with(&self, other: &Self) -> bool {
        matches!((&self.hash, &other.hash), (Some(a), Some(b)) if a != b)
            || matches!((self.length, other.length), (Some(a), Some(b)) if a != b)
    }
}

#[derive(Clone, Debug)]
pub struct IngressFrame {
    pub body: FrameBody,
    pub built_in_source: Option<SourceRef>,
    pub source_fingerprint: Option<String>,
    pub host: Option<String>,
    /// The family and kind prefixes the transport grant gave this frame;
    /// unknown for frames recorded before they were kept.
    pub family: Option<String>,
    pub write_kind_prefixes: Vec<String>,
    /// Offered events whose source did not supply a reading order.
    pub assign_orders: Vec<crate::EventId>,
    pub producer: String,
    /// The producer's own name for the frame, unique per producer.
    pub frame: String,
    /// A material frame registers its material like a source batch does.
    pub material: Option<SourceProgress>,
    /// Set when the frame was refused as a whole, with what the producer must
    /// do and the reason: it is recorded, with no events, so asking again
    /// gets the same answer.
    pub refusal: Option<(FrameRefusal, String)>,
    pub declarations: Vec<crate::KindDeclaration>,
    /// The source named at the start of a capture binding; otherwise unknown.
    pub source: Option<String>,
    pub event_types: Vec<String>,
    /// A planned write's events replace the complete output set of one key
    /// of the producer's derivation, as an in-daemon keyed batch does.
    pub replace: Option<FrameReplacement>,
}

/// The key a frame replaces and the position it was planned against.
#[derive(Clone, Debug, PartialEq)]
pub struct FrameReplacement {
    pub derivation: String,
    pub key: serde_json::Value,
    pub position: i64,
}

/// What a producer must do after a refused frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FrameRefusal {
    Conflict,
    Content,
    Bytes,
    Malformed,
    Configuration,
}

/// Counts of what admission did with the readings of one frame or batch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdmissionCounts {
    pub admitted: usize,
    /// Same content as the live reading: suppressed.
    pub repeats: usize,
    /// Newer readings that replaced (and archived) a live one.
    pub replaced: usize,
    /// Older readings of a record that has a newer live reading: suppressed.
    pub older: usize,
    /// Superseded by a newer reading of the same record in this batch.
    pub superseded: usize,
    /// Derived outputs dropped because an input they cite stopped being live
    /// after the derivation read it; the replacement input gets its own.
    pub superseded_input: usize,
    pub failures: usize,
    pub dirty_keys: usize,
    /// Live readings a replay archived before admitting its new readings.
    pub replay_archived: usize,
    /// Readings admission made for records their source dropped, one per
    /// live reading of each: offered beside the batch's own events.
    pub removed_at_source: usize,
}

/// One framed record's result: its events, or why the parser could not read it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum RecordOutcome {
    Events {
        location: Option<RecordLocation>,
        events: Vec<Event>,
    },
    /// The raw bytes stay in the material, so a retry is a replay of exactly
    /// those bytes.
    Failure {
        location: RecordLocation,
        reason: String,
    },
}

/// Progress of one source binding, committed with the batch's events.
#[derive(Clone, Debug)]
pub struct SourceProgress {
    /// The built-in source declaration the reading binding selected.
    pub source: Option<SourceRef>,
    /// Host attested by that binding, separately from the input's declared host.
    pub host: Option<String>,
    pub binding: String,
    /// Wrapped keys of sealed materials, stored with the material rows.
    pub data_keys: Vec<WrappedDataKey>,
    pub input: InputRef,
    pub observation: ObservationFacts,
    pub revision: RevisionChange,
    /// The material this batch's records were read from, already written to
    /// the content store. `None` when the observation found nothing new.
    pub material: Option<MaterialRef>,
    /// Where the next read starts, in the driver's terms.
    pub cursor: Value,
    /// The parser's carried state at the cursor.
    pub carry: Value,
    /// What the reader remembers once this batch's material is fully
    /// admitted, saved with the cursor so a restart reads only later parts.
    pub memory: Option<ReaderMemory>,
}

/// A reader's memory as of the end of one material, in the driver's own
/// encoding.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReaderMemory {
    pub material: MaterialId,
    pub bytes: std::sync::Arc<[u8]>,
}

/// The thing observed: a file path, a database, an API collection, a socket.
#[derive(schemars::JsonSchema, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputRef {
    pub kind: String,
    pub locator: String,
    pub host: String,
}

/// File facts from one look at an input.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservationFacts {
    pub observed_at: Option<Timestamp>,
    pub size: Option<u64>,
    pub mtime_ns: Option<i128>,
    pub ctime_ns: Option<i128>,
    pub inode: Option<u64>,
    /// The file system holding the file, by its stable identity (`f_fsid`),
    /// not `st_dev`, which some file systems assign anew on each mount.
    pub device: Option<u64>,
    /// Whether this look found a change; unchanged looks only advance a counter.
    pub changed: bool,
    /// Set when the input could not be read; the reason is shown in status.
    pub unavailable: Option<String>,
}

/// A sealed material's data key, wrapped for the sealed class.
#[derive(Clone, PartialEq, Eq)]
pub struct WrappedDataKey {
    pub material: MaterialId,
    pub key_ref: String,
    pub wrapped: Vec<u8>,
}

impl std::fmt::Debug for WrappedDataKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WrappedDataKey")
            .field("material", &self.material)
            .field("key_ref", &self.key_ref)
            .finish_non_exhaustive()
    }
}

/// How the input's content relates to its previous revision.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RevisionChange {
    /// Same revision; this batch appends to it or reads nothing new.
    Same,
    Appended,
    Rewritten,
    Replaced,
    Truncated,
    Snapshot,
}

/// A material whose bytes are already in the content store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MaterialRef {
    pub id: MaterialId,
    pub input: Option<InputId>,
    /// `blake3:<hex>` of the bytes.
    pub blob: String,
    pub length: u64,
    pub part_index: u32,
    pub previous_part: Option<MaterialId>,
    pub parser: String,
    pub parser_version: u32,
    /// Where the bytes came from and how to read them: path, media type,
    /// charset, and the driver's details.
    pub manifest: crate::Manifest,
}

/// Why a reading left the live set. Members of a moved chain carry the
/// reason of the move that took them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, crate::DbCheck)]
#[serde(rename_all = "snake_case")]
pub enum ArchiveReason {
    /// An archive operation, or the archive half of an undo.
    Archive,
    /// A replay read the record again.
    Replay,
    /// A newer reading of the same record replaced it.
    NewerReading,
    /// Its derivation key was computed again and no longer produced it.
    Recomputed,
    /// Its derivation switched to a version that recomputes history.
    VersionChange,
}

/// Requests that archive live readings in the same transaction as a batch's
/// new readings. Archive, restore, tombstone and undo are operations of their
/// own (`sinex_store::lifecycle`).
#[derive(Clone, Debug)]
pub enum ArchiveRequest {
    /// Archive the live readings a replay re-reads, before its new readings are
    /// admitted in the same transaction.
    Replay {
        scope: ReplayScope,
        operation: OperationId,
        /// First byte to include in the first material and first byte to
        /// exclude in the last. Interior materials are always read whole.
        offsets: std::ops::Range<Option<i64>>,
        /// Records whose replay failed; their live readings stay.
        failed_records: Vec<RecordLocation>,
    },
    /// The source no longer holds the records at these locations (a rewritten
    /// file without record IDs dropped them). Each live reading there gets a
    /// newer reading in state removed, through the usual identity rules.
    RemovedAtSource { locations: Vec<RecordLocation> },
}

/// Which live readings a replay re-reads: those read from `materials`,
/// optionally narrowed to some event types and a `ts_orig` window, and every
/// derived event that descends from them.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayScope {
    pub materials: Vec<MaterialId>,
    pub event_types: Option<Vec<String>>,
    pub from: Option<Timestamp>,
    pub until: Option<Timestamp>,
}

impl ReplayScope {
    /// Whether a new reading belongs to the scope (its material is checked by
    /// the caller, which only re-reads in-scope materials).
    pub fn includes(&self, event: &Event) -> bool {
        if let Some(types) = &self.event_types
            && !types.iter().any(|t| t == &event.event_type)
        {
            return false;
        }
        match (event.ts_orig.at, self.from, self.until) {
            (None, None, None) => true,
            (None, _, _) => false,
            (Some(at), from, until) => from.is_none_or(|f| at >= f) && until.is_none_or(|u| at < u),
        }
    }
}

/// How selecting a producer version treats its already stored outputs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DerivationHistory {
    Recompute,
    KeepHistory,
}
