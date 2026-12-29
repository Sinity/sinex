//! What producers hand the writer. A source batch carries its new cursor and
//! carried parser state, so events and progress commit in one transaction: a
//! cursor advances only when what it covers is stored.
use crate::{Event, InputId, MaterialId, OperationId, RecordLocation, RunId, Timestamp};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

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
        scope: DerivedScope,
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

/// What a derived batch covers (`BatchKind::Derived::scope`).
#[derive(Clone, Debug, PartialEq)]
pub enum DerivedScope {
    /// A keyed derivation's complete outputs for several keys, one batch
    /// record per key in the same order. Outputs a key produced before and no
    /// longer produces are archived; each dirty mark clears unless the key
    /// was dirtied again since.
    Keys {
        /// The input snapshot, shared across every piece of a split batch.
        position: i64,
        keys: Vec<ComputedKey>,
        /// How far archiving and tombstoning had gone when the inputs were read.
        read: ReadMark,
        /// The most previous outputs this batch may archive. A batch that
        /// would archive more is refused with `ArchiveFirst` naming
        /// them, and the caller archives them in earlier transactions
        /// ([`DerivedScope::Archive`]). `None` archives any number.
        replaces_at_most: Option<usize>,
    },
    /// A per-event derivation's outputs for committed events up to `position`.
    Position {
        /// Successfully computed inputs, including those with no output.
        inputs: Vec<Uuid>,
        position: i64,
        /// The last input covered at `position`; `None` covers all of it.
        after: Option<Uuid>,
        read: ReadMark,
    },
    /// A deterministic refusal of complete keys or inputs. Previous outputs
    /// stay live; an optional per-event position covers these diagnosed inputs.
    Refused {
        inputs: Vec<RefusedWork>,
        position: Option<i64>,
        /// The last input covered at `position`, as for `Position`.
        after: Option<Uuid>,
        read: ReadMark,
    },
    /// Recompute these keys (a version change, `sinexctl recompute`). Carries
    /// no events; the keys are marked dirty like admission marks them.
    Recompute {
        keys: Vec<Value>,
        /// The pending whole-history recompute this batch completes: the
        /// batch carrying the last of its keys ends the operation.
        settles: Option<Uuid>,
    },
    /// Atomically select a compared producer and schedule its outputs. A
    /// selection that recomputes history leaves the previous outputs live and
    /// its switch operation unfinished, with every key of the derivation
    /// waiting while the writer that selected it runs: the
    /// caller archives the outputs in [`DerivedScope::Archive`] batches and
    /// ends the switch with [`DerivedScope::Switched`].
    Select {
        selection: Selection,
        keys: Vec<Value>,
    },
    /// Archive these live outputs of the derivation with their chains, in a
    /// transaction of their own: the part of a large replacement or of a
    /// version switch that one transaction is not to hold the writer for.
    /// Carries no events. Outputs that are no longer live are passed over.
    Archive {
        outputs: Vec<Uuid>,
        /// The keys whose replacement this is part of, each with the dirty
        /// mark its computation saw. They stay dirty with that mark, so the
        /// batch that completes the replacement clears it and an interrupted
        /// replacement is computed again.
        replacing: Vec<(Value, i64)>,
        /// The unfinished switch operation the outputs are archived under;
        /// the keys this batch dirties wait for its end.
        switch: Option<Uuid>,
    },
    /// End a switch whose previous outputs are archived: its operation gets
    /// its result, the keys it held are released and a per-event derivation
    /// starts reading its inputs again from the beginning.
    Switched { operation: Uuid },
    /// Stored inputs of keys, from history the runner paged through: each
    /// pair is a key and an event its key function names it for. Carries no
    /// events and marks nothing dirty.
    Inputs { inputs: Vec<(Value, Uuid)> },
    /// End the registration of a derivation the build no longer has, after
    /// its outputs were archived: its registration, progress, pending work,
    /// diagnoses and stored inputs go. Output memberships stay with the
    /// archived outputs they describe. Carries no events.
    Forget,
}

/// One native work identity, distinct even when a keyed value is a UUID.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RefusedInput {
    Key(Value),
    Input(Uuid),
}

/// An input failure at the exact snapshot that computed it. Newer dirt wins.
#[derive(Clone, Debug, PartialEq)]
pub struct RefusedWork {
    pub input: RefusedInput,
    pub input_seq: i64,
    /// A public cause/field pointer or SQLSTATE, never payload values.
    pub reason: String,
}

/// How far archiving and tombstoning had gone when a derivation read its
/// inputs: if neither has moved since, every input it read is still live and
/// admission need not look.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ReadMark {
    /// The newest visibility change (`audit.archive_changes`).
    pub changes: i64,
    /// How many readings had been tombstoned.
    pub tombstoned: i64,
}

impl ReadMark {
    /// Whether nothing was archived or tombstoned between this mark and
    /// `now`, so that every reading selected under it is known to be live
    /// without looking. A `false` says only that somebody has to look.
    pub fn covers(self, now: Self) -> bool {
        now.changes <= self.changes && now.tombstoned <= self.tombstoned
    }
}

/// One key of a [`DerivedScope::Keys`] batch.
#[derive(Clone, Debug, PartialEq)]
pub struct ComputedKey {
    pub key: Value,
    /// The dirty mark the computation saw; a later mark survives.
    pub dirty_seq: i64,
    pub wait: Option<crate::derivation::Wait>,
    /// The spans its computation read; they replace the key's previous
    /// reads. An outside producer's replacement records none.
    pub reads: Vec<crate::derivation::Read>,
}

/// A producer switch selected from a completed comparison.
#[derive(Clone, Debug, PartialEq)]
pub struct Selection {
    pub comparison: i64,
    pub operation: Uuid,
    pub actor: String,
    pub history: DerivationHistory,
    pub version: i64,
    /// The build that switches. It made the comparison, and the switch
    /// operation records it; the selection itself is the version.
    pub build: String,
    pub settings: String,
    pub inputs: Vec<String>,
    pub outputs: Vec<String>,
    pub kind: String,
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

#[cfg(test)]
mod tests;
