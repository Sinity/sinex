//! What travels over NATS: the ingress where outside producers send materials
//! and events, their acknowledgments, and the confirmed stream of committed
//! events in commit order.
//!
//! Subjects, all under one root (`sinex` when deployed):
//!
//! | Subject | Who publishes | What |
//! |---|---|---|
//! | `<root>.ingress.<producer>` | the producer | an [`Ingress`] frame, into the ingress stream |
//! | `<root>.ack.<producer>` | `sinexd` | the [`Acknowledgment`] of each frame |
//! | `<root>.recorded.<producer>` | the producer, as a request | [`RecordedQuery`]: what Sinex recorded for these frames |
//! | `<root>.materials.<producer>` | the producer, as a request | [`Materials`]: a page of the materials it registered |
//! | `<root>.lifecycle.<producer>` | the producer, as a request | [`Lifecycle`]: archive, restore, undo or tombstone, with the producer as actor |
//! | `<root>.confirmed.event.<class>.<event type>` | `sinexd` | a [`Confirmed::Event`] reference; consumers fetch the events in pages ([`FetchEvents`]) |
//! | `<root>.confirmed.lifecycle.<class>.<event type>` | `sinexd` | a [`Confirmed::Archived`], [`Confirmed::Restored`] or [`Confirmed::Tombstoned`] message |
//!
//! Each producer's credentials allow only its own subjects
//! ([`Subjects::producer_permissions`]), so the producer named in a subject is
//! the producer that sent it.
mod recorded;
pub use recorded::*;

use serde::{Deserialize, Serialize};
use serde_json::Value;
pub use sinex_model::SourceRef;
use sinex_model::{Class, EventId, InputRef, MaterialId, RecordLocation, RunId, Timestamp};

/// Subject and stream names under one root.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Subjects {
    root: String,
}

impl Subjects {
    /// `root` is a subject token: `sinex` when deployed, a unique prefix in
    /// tests.
    pub fn new(root: impl Into<String>) -> Self {
        Self { root: root.into() }
    }

    pub fn sinex() -> Self {
        Self::new("sinex")
    }

    pub fn root(&self) -> &str {
        &self.root
    }

    /// A stream name derived from the root: `SINEX_<NAME>`.
    fn stream(&self, name: &str) -> String {
        let root: String = self
            .root
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() {
                    c.to_ascii_uppercase()
                } else {
                    '_'
                }
            })
            .collect();
        format!("{root}_{name}")
    }

    pub fn confirmed_stream(&self) -> String {
        self.stream("CONFIRMED")
    }

    pub fn ingress_stream(&self) -> String {
        self.stream("INGRESS")
    }

    pub fn confirmed_event(&self, class: &str, event_type: &str) -> String {
        format!("{}.confirmed.event.{class}.{event_type}", self.root)
    }
    pub fn confirmed_lifecycle(&self, class: &str, event_type: &str) -> String {
        format!("{}.confirmed.lifecycle.{class}.{event_type}", self.root)
    }
    pub fn confirmed_control(&self) -> String {
        format!("{}.confirmed.control", self.root)
    }
    pub fn confirmed_consumer(&self, producer: &str) -> String {
        format!("{}.confirmed_consumer.{producer}", self.root)
    }
    pub fn confirmed_consumer_all(&self) -> String {
        format!("{}.confirmed_consumer.*", self.root)
    }
    pub fn consumer_name(&self, scope: &str) -> String {
        format!("sinex-{scope}")
    }
    pub fn inbox_prefix(&self, producer: &str) -> String {
        format!("_INBOX.{producer}")
    }

    /// Every confirmed-stream subject.
    pub fn confirmed_all(&self) -> String {
        format!("{}.confirmed.>", self.root)
    }

    pub fn ingress(&self, producer: &str) -> String {
        format!("{}.ingress.{producer}", self.root)
    }

    pub fn ingress_all(&self) -> String {
        format!("{}.ingress.*", self.root)
    }

    pub fn ack(&self, producer: &str) -> String {
        format!("{}.ack.{producer}", self.root)
    }

    pub fn recorded(&self, producer: &str) -> String {
        format!("{}.recorded.{producer}", self.root)
    }

    pub fn recorded_all(&self) -> String {
        format!("{}.recorded.*", self.root)
    }

    pub fn connect(&self, producer: &str) -> String {
        format!("{}.connect.{producer}", self.root)
    }

    pub fn connect_all(&self) -> String {
        format!("{}.connect.*", self.root)
    }

    pub fn materials(&self, producer: &str) -> String {
        format!("{}.materials.{producer}", self.root)
    }

    pub fn materials_all(&self) -> String {
        format!("{}.materials.*", self.root)
    }

    pub fn replay_scope(&self, producer: &str) -> String {
        format!("{}.replay_scope.{producer}", self.root)
    }

    pub fn replay_scope_all(&self) -> String {
        format!("{}.replay_scope.*", self.root)
    }

    pub fn lifecycle(&self, producer: &str) -> String {
        format!("{}.lifecycle.{producer}", self.root)
    }

    pub fn lifecycle_all(&self) -> String {
        format!("{}.lifecycle.*", self.root)
    }

    /// The producer an ingress, have, materials or lifecycle subject names, if
    /// it is one of ours and a valid producer name.
    pub fn producer_of<'a>(&self, subject: &'a str) -> Option<&'a str> {
        let rest = subject
            .strip_prefix(self.root.as_str())?
            .strip_prefix('.')?;
        let producer = rest
            .strip_prefix("ingress.")
            .or_else(|| rest.strip_prefix("connect."))
            .or_else(|| rest.strip_prefix("recorded."))
            .or_else(|| rest.strip_prefix("materials."))
            .or_else(|| rest.strip_prefix("lifecycle."))
            .or_else(|| rest.strip_prefix("replay_scope."))
            .or_else(|| rest.strip_prefix("public_context."))
            .or_else(|| rest.strip_prefix("fetch_events."))
            .or_else(|| rest.strip_prefix("fetch_material."))
            .or_else(|| rest.strip_prefix("confirmed_consumer."))?;
        valid_producer(producer).then_some(producer)
    }

    pub fn public_context(&self, producer: &str) -> String {
        format!("{}.public_context.{producer}", self.root)
    }
    pub fn public_context_all(&self) -> String {
        format!("{}.public_context.*", self.root)
    }

    pub fn fetch_events(&self, producer: &str) -> String {
        format!("{}.fetch_events.{producer}", self.root)
    }
    pub fn fetch_events_all(&self) -> String {
        format!("{}.fetch_events.*", self.root)
    }

    pub fn fetch_material(&self, producer: &str) -> String {
        format!("{}.fetch_material.{producer}", self.root)
    }
    pub fn fetch_material_all(&self) -> String {
        format!("{}.fetch_material.*", self.root)
    }

    pub fn backup(&self, producer: &str) -> String {
        format!("{}.backup.{producer}", self.root)
    }
    pub fn backup_inbox(&self, producer: &str) -> String {
        format!("_SINEX_BACKUP.{producer}")
    }

    /// Each NATS user is confined to its own subjects and reply inboxes.
    /// Publishing ingress or requesting lifecycle changes requires a write grant.
    pub fn producer_permissions(
        &self,
        producer: &str,
        scope: Option<&str>,
        may_write: bool,
    ) -> (Vec<String>, Vec<String>) {
        let mut publish = vec![
            format!("{}.>", self.backup_inbox(producer)),
            self.connect(producer),
            self.recorded(producer),
            self.materials(producer),
            self.replay_scope(producer),
            self.public_context(producer),
            self.fetch_events(producer),
            self.fetch_material(producer),
            self.confirmed_consumer(producer),
            format!("{}.>", self.inbox_prefix(producer)),
        ];
        if may_write {
            publish.extend([self.ingress(producer), self.lifecycle(producer)]);
        }
        if let Some(scope) = scope {
            let stream = self.confirmed_stream();
            let consumer = self.consumer_name(scope);
            publish.extend([
                format!("$JS.API.STREAM.INFO.{stream}"),
                format!("$JS.API.CONSUMER.INFO.{stream}.{consumer}"),
                format!("$JS.API.CONSUMER.MSG.NEXT.{stream}.{consumer}"),
                format!("$JS.ACK.{stream}.{consumer}.>"),
            ]);
        }
        (
            publish,
            vec![
                self.ack(producer),
                self.backup(producer),
                format!("{}.>", self.backup_inbox(producer)),
                format!("{}.>", self.inbox_prefix(producer)),
            ],
        )
    }

    /// A NATS server `authorization` block: the daemon user with full access,
    /// and one user per producer limited to its own subjects, each given as
    /// its name and the bcrypt hash of its password, which the server checks
    /// passwords against.
    pub fn authorization(
        &self,
        daemon: (&str, &str),
        producers: &[(&str, &str)],
        consumers: &[(&str, String)],
        writers: &[&str],
    ) -> String {
        let quote = |s: &str| serde_json::to_string(s).expect("strings serialize");
        let list = |items: &[String]| {
            items
                .iter()
                .map(|s| quote(s))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let mut users = vec![format!(
            "{{ user: {}, password: {} }}",
            quote(daemon.0),
            quote(daemon.1)
        )];
        for (producer, password) in producers {
            let (publish, subscribe) = self.producer_permissions(
                producer,
                consumers
                    .iter()
                    .find(|(identity, _)| identity == producer)
                    .map(|(_, scope)| scope.as_str()),
                writers.contains(producer),
            );
            users.push(format!(
                "{{ user: {}, password: {}, permissions: {{ publish: {{ allow: [{}] }}, subscribe: {{ allow: [{}] }} }} }}",
                quote(producer),
                quote(password),
                list(&publish),
                list(&subscribe)
            ));
        }
        format!(
            "authorization {{ users = [\n  {}\n] }}",
            users.join(",\n  ")
        )
    }
}

/// Producer names are one subject token: lowercase letters, digits, `-`, `_`.
pub fn valid_producer(name: &str) -> bool {
    !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_')
}

/// One frame a producer sends. `frame` is the producer's own name for it,
/// unique per producer: sending the same frame again returns the recorded
/// acknowledgment instead of admitting anything twice.
///
/// A frame is one NATS message, so it fits the server's `max_payload`. Bytes
/// of any size reach Sinex through the frame's directory: written there
/// by a producer on the same host, or sent in [`Ingress::Chunk`]s by one that
/// is not. A producer splits many events across frames, and sends a frame too
/// large for one message as an [`Ingress::LargeFrame`].
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Ingress {
    RegisterKinds {
        frame: String,
        declarations: Vec<sinex_model::KindDeclaration>,
    },
    ReplaySequence {
        frame: String,
        sequence: Box<ProducerReplay>,
    },
    /// Register a material. Its bytes are in the content store already, or
    /// in this frame's directory, from where Sinex stores them before
    /// admitting the frame. Send it, and wait for its acknowledgment, before
    /// events that cite it.
    Material {
        frame: String,
        material: Box<MaterialFrame>,
    },
    /// Evaluator reports from a product whose grant forwards signals: this
    /// host's deliverer takes them in with its own and routes their firings.
    Signals {
        frame: String,
        reports: Vec<signals::Report>,
        class: Class,
    },
    Events {
        frame: String,
        /// The producer's source declaration; absent only for contracts Sinex declares.
        source: Option<SourceRef>,
        events: Vec<ProducerEvent>,
        /// Records the producer's parser could not read. Their bytes stay in
        /// the cited material, so a replay can read them again.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        failures: Vec<ProducerFailure>,
    },
    /// Events planned from a read, admitted only while no reading in the
    /// planned read's scopes was admitted, archived or restored after its
    /// position. A stale write is refused as a conflict and commits nothing;
    /// the producer reads again and sends a new frame. Scopes name kinds the
    /// producer may read, and only readings of its classes count.
    Write {
        frame: String,
        source: Option<SourceRef>,
        planned_read: sinex_model::planned_read::PlannedRead,
        events: Vec<ProducerEvent>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        failures: Vec<ProducerFailure>,
        /// The events are the complete outputs of this key, replacing the
        /// key's earlier outputs; no events clears the key.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        replace: Option<Replacement>,
    },
    /// Part of the bytes named `blob`, raw in the NATS payload, starting at `offset`
    /// of `total`, for the frame named `for_frame`: how a producer on another
    /// host fills that frame's directory. Chunks are sent in order;
    /// Sinex keeps what it has by offset and checks the bytes against their
    /// name when the last arrives, so chunks sent again under new frame names
    /// (a new attempt) change nothing they already delivered.
    Chunk {
        /// Location-free shared encoding descriptor; offsets and total count encoded bytes.
        descriptor: Vec<u8>,
        frame: String,
        for_frame: String,
        blob: String,
        offset: u64,
        total: u64,
        #[serde(skip)]
        data: Vec<u8>,
    },
    /// A material or events frame too large for one message, written to this
    /// frame's directory as the bytes named `blob` (its JSON). Sinex
    /// handles it as that frame and records it under this frame's name.
    LargeFrame {
        frame: String,
        blob: String,
        length: u64,
    },
}

impl Ingress {
    pub fn frame(&self) -> &str {
        match self {
            Ingress::RegisterKinds { frame, .. }
            | Ingress::ReplaySequence { frame, .. }
            | Ingress::Material { frame, .. }
            | Ingress::Events { frame, .. }
            | Ingress::Write { frame, .. }
            | Ingress::Signals { frame, .. }
            | Ingress::Chunk { frame, .. }
            | Ingress::LargeFrame { frame, .. } => frame,
        }
    }

    /// Bind the original frame bytes. A large frame's envelope names
    /// that same body, independent of the transport used to deliver it.
    pub fn body_identity(frame: Option<&Self>, envelope: &[u8]) -> sinex_model::FrameBody {
        let (hash, length) = match frame {
            Some(Self::LargeFrame { blob, length, .. }) => (blob.clone(), *length),
            Some(chunk @ Self::Chunk { data, .. }) => {
                let header = serde_json::to_vec(chunk).expect("chunk metadata serializes");
                let mut hash = blake3::Hasher::new();
                hash.update(&header);
                hash.update(data);
                (
                    format!("blake3:{}", hash.finalize().to_hex()),
                    (header.len() + data.len()) as u64,
                )
            }
            _ => (
                format!("blake3:{}", blake3::hash(envelope).to_hex()),
                envelope.len() as u64,
            ),
        };
        sinex_model::FrameBody {
            hash: Some(hash),
            length: Some(length),
        }
    }
}

/// One key of a derivation covered exclusively by the authenticated
/// producer's write grant. Its complete output set may be empty.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Replacement {
    pub derivation: String,
    pub key: Value,
}

/// The declarations a producer used while parsing a replacement, by hash.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct DeclarationHash {
    pub kind: sinex_model::KindRef,
    pub hash: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ReplayScopeQuery {
    #[serde(default)]
    pub after: Option<MaterialId>,
    pub materials: Vec<MaterialId>,
    pub event_types: Option<Vec<String>>,
    pub from: Option<Timestamp>,
    pub until: Option<Timestamp>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ReplaySelection {
    pub root: MaterialId,
    pub materials: Vec<ReplayMaterial>,
    pub rows: u64,
    pub expected_live_hash: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReplayMaterial {
    pub id: MaterialId,
    pub blob: String,
    pub length: u64,
}

/// One completely parsed replacement. Acquisition can spool while publication
/// for this sequence waits for its atomic acknowledgment.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ProducerReplay {
    pub source: SourceRef,
    pub operation: sinex_model::OperationId,
    pub root: MaterialId,
    pub materials: Vec<ReplayMaterial>,
    pub event_types: Option<Vec<String>>,
    pub from: Option<Timestamp>,
    pub until: Option<Timestamp>,
    pub declarations: Vec<DeclarationHash>,
    pub parser_build: String,
    pub parser_version: String,
    pub expected_live_hash: String,
    pub batches: Vec<ReplayBatch>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ReplayBatch {
    pub events: Vec<ProducerEvent>,
    pub failures: Vec<ProducerFailure>,
}

/// A record a producer's parser could not read.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ProducerFailure {
    pub location: RecordLocation,
    pub reason: String,
}

/// A material an outside producer read: what it was read from and its bytes,
/// named by their BLAKE3 hash.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct MaterialFrame {
    pub source: SourceRef,
    pub id: MaterialId,
    /// What the material was read from.
    pub input: InputRef,
    /// `blake3:<hex>` of the bytes.
    pub blob: String,
    pub length: u64,
    /// The bytes as content-defined chunks, in order, for an input its source
    /// rewrites whole: Sinex stores only the chunks it does not hold, and the
    /// chunks read back as exactly `blob`. Empty when the bytes are one blob.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub chunks: Vec<MaterialChunk>,
    pub parser: String,
    pub parser_version: u32,
    #[serde(default)]
    pub part_index: u32,
    #[serde(default)]
    pub previous_part: Option<MaterialId>,
    /// What the bytes are and how to read them.
    pub manifest: sinex_model::Manifest,
}

/// One content-defined chunk of a material: `blake3:<hex>` of its bytes and
/// their length.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct MaterialChunk {
    pub blob: String,
    pub length: u64,
}

/// An event as a producer sends it: a registered event type and its payload,
/// with where it came from. Sinex decodes the payload into the type's Rust
/// form, so the type's identity, time and removal rules apply as for every
/// other source.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ProducerEvent {
    pub kind: sinex_model::KindRef,
    pub payload: Value,
    /// Where in a registered material the record starts. Absent for an event
    /// derived from `parents`.
    #[serde(default)]
    pub location: Option<RecordLocation>,
    /// Output number when one record yields several events.
    #[serde(default)]
    pub output_index: u64,
    #[serde(default)]
    pub parents: Vec<EventId>,
    /// An explicit source order, or `None` for a writer-assigned order for this stable record key.
    #[serde(default)]
    pub reading_order: Option<i64>,
    #[serde(default)]
    pub class: Class,
}

impl ProducerEvent {
    /// The producer protocol compares the kind name and compact, ordered
    /// payload as offered, before kind validation or normalization. The wire
    /// carries neither the native parser's revision nor a record end offset.
    pub fn record_hash(&self) -> [u8; 32] {
        let mut hash = blake3::Hasher::new();
        hash.update(self.kind.name.as_bytes());
        hash.update(&[0]);
        serde_json::to_writer(&mut hash, &self.payload).expect("JSON values serialize");
        *hash.finalize().as_bytes()
    }
}

/// What Sinex recorded for one frame. Persisted with the frame's events and
/// returned again for the same frame.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Acknowledgment {
    /// The order Sinex recorded the frame in.
    pub number: i64,
    pub frame: String,
    /// The recorded body's identity, including for a conflict refusal.
    #[serde(flatten)]
    pub body: sinex_model::FrameBody,
    #[serde(flatten)]
    pub result: FrameResult,
}

/// What admission did with one frame.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum FrameResult {
    /// Events, material, signal and chunk frames.
    Admitted {
        /// The material a material frame registered.
        material: Option<MaterialId>,
        /// Events admitted as new or newer readings.
        admitted: Vec<EventId>,
        counts: sinex_model::AdmissionCounts,
        /// The last commit position of the frame's events; none when the
        /// frame admitted nothing new.
        commit_seq: Option<i64>,
    },
    /// Kind declarations registered, with their definition hashes.
    KindsRegistered {
        kinds: Vec<(sinex_model::KindRef, String)>,
    },
    /// A producer replay's replacement readings.
    Replayed {
        operation: sinex_model::OperationId,
        admitted: Vec<EventId>,
        commit_seq: Option<i64>,
    },
    /// The whole frame was refused; a refusal is never an empty success.
    Refused {
        kind: sinex_model::FrameRefusal,
        reason: String,
    },
}

impl Acknowledgment {
    pub fn refusal(&self) -> Option<(sinex_model::FrameRefusal, &str)> {
        match &self.result {
            FrameResult::Refused { kind, reason } => Some((*kind, reason)),
            _ => None,
        }
    }

    /// The last commit position of the frame's events.
    pub fn commit_seq(&self) -> Option<i64> {
        match &self.result {
            FrameResult::Admitted { commit_seq, .. } | FrameResult::Replayed { commit_seq, .. } => {
                *commit_seq
            }
            FrameResult::KindsRegistered { .. } | FrameResult::Refused { .. } => None,
        }
    }

    /// Events the frame admitted as new or newer readings.
    pub fn admitted(&self) -> &[EventId] {
        match &self.result {
            FrameResult::Admitted { admitted, .. } | FrameResult::Replayed { admitted, .. } => {
                admitted
            }
            FrameResult::KindsRegistered { .. } | FrameResult::Refused { .. } => &[],
        }
    }
}

/// A page of events to read by ID, such as the references of one batch of
/// confirmed-stream messages. Payload reads use the authenticated subject
/// identity, never an identity from the body.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct FetchEvents {
    pub events: Vec<EventId>,
}

/// The authenticated event-read subject accepts an admitted-ID page or one
/// exact execution UUID. The existing admitted-ID wire shape is unchanged.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum EventRead {
    ById(FetchEvents),
    Execution(ExecutionLookup),
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ExecutionLookup {
    pub execution: uuid::Uuid,
    pub as_of: Option<i64>,
    #[serde(default)]
    pub include_contents: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "reply", rename_all = "snake_case")]
pub enum ExecutionLookupReply {
    Execution { context: Value },
    Refused(FetchRefusal),
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FetchRefusalKind {
    Denied,
    Missing,
    Locked,
    Invalid,
    Unavailable,
}
/// A payload erased by Sinex. Only the confirmed stream completes its original slot.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ErasedEvent {
    pub event: EventId,
    pub commit_seq: i64,
    pub original_commit_seq: i64,
}

/// Why a payload read was refused.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct FetchRefusal {
    pub kind: FetchRefusalKind,
    pub reason: String,
}

/// The answer to [`FetchEvents`]: one item per requested ID, in request
/// order, read at one database snapshot under the caller's grants, or a
/// refusal of the whole request (no read grant, a malformed request, an
/// outage).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "reply", rename_all = "snake_case")]
pub enum FetchEventsReply {
    Events { events: Vec<FetchedEvent> },
    Refused(FetchRefusal),
}

/// One requested event as the caller's grants allow it to be read.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "form", rename_all = "snake_case")]
pub enum FetchedEvent {
    Event(Box<ConfirmedEvent>),
    /// The event was tombstoned: its skeleton. Unknown historical positions
    /// stay unavailable, as a refusal.
    Erased(ErasedEvent),
    Refused {
        event: EventId,
        refusal: FetchRefusal,
    },
}
#[derive(Clone, Debug, schemars::JsonSchema, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct FetchMaterial {
    pub material: MaterialId,
    /// First decoded byte, inclusive.
    pub offset: u64,
    /// Last decoded byte, exclusive; omitted means the material's end.
    pub end: Option<u64>,
    /// Maximum decoded bytes in this page. Continue at `next_offset`.
    pub byte_budget: u64,
}
impl FetchMaterial {
    pub fn new(material: MaterialId) -> Self {
        Self {
            material,
            offset: 0,
            end: None,
            byte_budget: 1024 * 1024,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "reply", rename_all = "snake_case")]
pub enum FetchMaterialReply {
    Material {
        material: Box<MaterialFrame>,
        offset: u64,
        bytes: Vec<u8>,
        next_offset: Option<u64>,
    },
    Refused(FetchRefusal),
}
/// A broadcast is only a wakeup hint. Progress requires the complete, checked
/// acknowledgment.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct AckHint {
    pub number: i64,
    pub frame_hash: String,
}

pub const PRODUCER_VERSION: u32 = 10;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HelloKind {
    pub kind: sinex_model::KindRef,
    pub recall_class: sinex_model::event_types::RecallClass,
}

/// Checked against registered kind versions before publication.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProducerHello {
    pub version: u32,
    pub event_types: Vec<HelloKind>,
    pub class: Class,
}

impl Default for ProducerHello {
    fn default() -> Self {
        Self {
            version: PRODUCER_VERSION,
            event_types: Vec::new(),
            class: Class::Open,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "reply", rename_all = "snake_case")]
pub enum ProducerWelcome {
    Welcome {
        /// The kind family the producer's grants configure.
        family: Option<String>,
        /// Whether this producer publishes its family's canonical readings.
        canonical_publisher: bool,
    },
    Refused {
        reason: String,
    },
}

/// A request on `<root>.recorded.<producer>`: which of these frames Sinex has
/// recorded. The reply is a framed [`RecordedPage`]. Continue after its
/// `next` number to retrieve every matching acknowledgment; missing frames
/// were not received.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct RecordedQuery {
    /// Materials asked about one by one, independent of acknowledgment paging.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub continuations: Vec<RecordedContinuationRequest>,
    #[serde(default)]
    pub frames: Vec<String>,
    #[serde(default)]
    pub numbers: Vec<i64>,
    #[serde(default)]
    pub after: i64,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct RecordedPage {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub continuations: Vec<RecordedContinuation>,
    pub acknowledgments: Vec<Acknowledgment>,
    pub next: Option<i64>,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct MaterialsPage {
    pub materials: Vec<ProducerMaterial>,
    pub next: Option<i64>,
}

/// A request on `<root>.materials.<producer>`: the materials this producer
/// registered and Sinex still holds, in the order Sinex recorded them,
/// starting after the frame numbered `after`. A producer that keeps nothing of
/// its own rebuilds what it sent from these pages. The framed [`MaterialsPage`]
/// contains at most `limit` materials and the number to continue after.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Materials {
    #[serde(default)]
    pub after: i64,
    pub limit: u32,
}

/// One registered material, as its frame described it.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ProducerMaterial {
    /// The order Sinex recorded the frame in; the next page starts after it.
    pub number: i64,
    pub frame: String,
    pub material: MaterialFrame,
}

/// A request on `<root>.lifecycle.<producer>`: the same archive, restore,
/// tombstone or undo a CLI or MCP caller makes, with the producer as the
/// actor. Outside producers only add; this is how they take something out
/// of the live set. The reply is a [`crate::Reply`]: ok with the cascade,
/// refused naming what cannot move, or stopped early naming what moved.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Lifecycle {
    pub act: sinex_model::lifecycle::Act,
    pub scope: sinex_model::lifecycle::Scope,
    /// Return the cascade the operation would apply and change nothing.
    #[serde(default)]
    pub compare: bool,
}

/// One message on the confirmed stream.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Confirmed {
    /// Every change through this position has been delivered. Only this boundary advances a scalar consumer.
    PositionComplete {
        commit_seq: i64,
    },
    /// The recorded history does not give a position; consumers report a gap without advancing.
    Gap {
        reason: String,
    },
    /// A committed event, by reference: consumers fetch its body in pages
    /// ([`FetchEvents`]) under their own grants.
    Event(EventReference),
    Archived(Archived),
    /// An archived reading is live again at a new position.
    Restored(Restored),
    /// The event was tombstoned: a consumer drops anything it kept of it.
    Tombstoned {
        /// Historical tombstones may predate recorded commit boundaries.
        #[serde(default)]
        commit_seq: Option<i64>,
        /// The removed reading's original position, when the recorded history gives it.
        #[serde(default)]
        original_commit_seq: Option<i64>,
        event: EventId,
        operation: sinex_model::OperationId,
    },
}

/// A committed event without its body: only what its tombstone skeleton
/// keeps forever, so nothing holding a reference ever needs erasing.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct EventReference {
    pub commit_seq: i64,
    pub event: EventId,
    pub event_type: String,
    pub class: Class,
}

/// A committed event, as a snapshot or a fetch carries it.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ConfirmedEvent {
    /// Absent for older readings whose registered source is unknown.
    pub source_ref: Option<SourceRef>,
    pub source_fingerprint: Option<String>,
    pub producer_family: Option<String>,
    pub producer_identity: Option<String>,
    pub kind_version: u64,
    /// The registered definition of this reading's kind version.
    pub kind_definition_hash: String,
    pub validation: sinex_model::Validation,
    pub commit_seq: i64,
    pub id: EventId,
    pub event_type: String,
    pub source: String,
    pub run: RunId,
    pub location: Option<RecordLocation>,
    pub output_index: u64,
    pub parents: Vec<EventId>,
    pub ts_orig: Option<Timestamp>,
    pub ts_quality: String,
    pub ts_coided: Option<Timestamp>,
    pub ts_persisted: Timestamp,
    pub record_state: String,
    pub class: Class,
    pub equivalence_key: Option<String>,
    /// Which of two readings of one record is newer.
    pub reading_order: i64,
    /// The hash of the record a reading was read from, distinct from the payload identity.
    pub record_hash: String,
    pub payload: Value,
    pub payload_identity: crate::PayloadIdentity,
}

/// A reading taken out of the live set.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Archived {
    pub change_seq: i64,
    pub event: EventId,
    /// The commit position at which it was archived.
    pub archived_seq: i64,
    pub reason: sinex_model::ArchiveReason,
    pub replaced_by: Option<EventId>,
    pub operation: Option<sinex_model::OperationId>,
}

/// Restoration changes visibility; it does not admit a second Event.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Restored {
    pub change_seq: i64,
    pub event: EventId,
    pub restored_seq: i64,
    pub operation: Option<sinex_model::OperationId>,
}

#[cfg(test)]
mod tests;

/// The daemon selects and provisions the authenticated identity's scoped
/// consumer. Delivery resumes after `completion` when it is given, else after
/// the applied snapshot's `start`, else from the first message when `after`
/// is zero.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ConfirmedConsumer {
    pub after: i64,
    /// The completion marker saved with `after`, not the latest staged
    /// message or the broker's acknowledged position.
    pub completion: Option<crate::DeliveredCompletion>,
    /// The snapshot applied at `after`, until a completion marker replaces it.
    #[serde(default)]
    pub start: Option<crate::SnapshotStart>,
    pub cache: String,
    #[serde(default)]
    pub status_only: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "reply", rename_all = "snake_case")]
pub enum ConfirmedConsumerReply {
    /// This stream instance starts at a current-state origin. Install a
    /// complete snapshot ([`crate::ReplayQuery::Snapshot`]) before following it.
    SnapshotRequired {
        origin: i64,
        position: i64,
        scope: String,
        stream_instance: String,
    },
    /// The scoped durable consumer to read; `stream_instance` is absent for
    /// a status-only request, which provisions nothing.
    Provisioned {
        position: i64,
        stream: String,
        stream_instance: Option<String>,
        consumer: String,
        scope: String,
    },
    /// The requested position is past the committed history at `position`.
    Gap {
        position: i64,
        scope: String,
        reason: String,
    },
    /// The caller can distinguish loss of its read grant from an unavailable stream.
    Refused(FetchRefusal),
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct ReplayScopePage {
    pub sequences: Vec<ReplaySelection>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub refusals: Vec<ReplayScopeRefusal>,
    pub next: Option<MaterialId>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReplayScopeRefusal {
    /// The group's root, or the requested ID when it has no registration.
    pub target: MaterialId,
    pub reason: String,
}
