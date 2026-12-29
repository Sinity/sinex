//! Sinex's shared types. Every other crate speaks in these: identifiers, the
//! three clocks, record locations, equivalence keys, typed payloads, events and
//! the batches producers hand to admission. Nothing here does IO.

// The derives in `sinex-macros` name `::sinex_model`; this lets them work here too.
extern crate self as sinex_model;

pub mod accounting;
pub mod backup;
pub mod batch;
pub mod bus;
pub mod clock;
pub mod coverage;
pub mod cursor_delta;
pub mod derivation;
pub mod event;
pub mod event_types;
pub mod id;
pub mod kinds;
pub mod lifecycle;
pub mod manifest;
pub mod payload;
pub mod planned_read;
pub mod presentation;
pub mod privacy;
pub mod query_definition;
pub mod query_reply;
pub mod record;
pub mod search_text;
pub mod source;
pub mod span;
pub mod stage;
pub mod state_transition;
pub mod time_settings;

pub use accounting::Accounting;
pub use batch::{
    AdmissionCounts, ArchiveReason, ArchiveRequest, Batch, BatchKind, DerivationHistory, FrameBody,
    FrameRefusal, FrameReplacement, IngressFrame, InputRef, MaterialRef, ObservationFacts,
    ProducerReplayReadings, ReaderMemory, RecordOutcome, ReplayScope, RevisionChange,
    SourceProgress, SourceRef, WrappedDataKey,
};
pub use clock::{TimeQuality, Timestamp, TsOrig};
pub use event::{BuildError, Event, Origin, ReadingOrder, RecordLocation, RecordState};
pub use id::{
    EventId, InputId, MaterialId, ObservationId, OperationId, RevisionId, RunId, TokenLifetime,
    uuid7_millisecond,
};
pub use kinds::{FieldHint, KindDeclaration, KindRef, Search, Validation};
pub use manifest::{Manifest, MaterialRole, Member};
pub use payload::{DbCheck, EquivalenceKey, EventPayload, OwnedBlob, Payloads, ReplaceRule};
pub use privacy::Class;
pub use sinex_macros::{DbCheck, EventPayload};
pub use source::{Expectation, SnapshotCatalog, SourceDeclaration, SourceState};

/// Re-exports the derives' generated code relies on.
#[doc(hidden)]
pub mod __private {
    pub use schemars;
    pub use serde_json;
}

pub mod json;
