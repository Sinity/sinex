//! PostgreSQL and the content store. Admission is the only route by which an
//! event is stored; its statements live here and run inside the writer task's
//! transaction in `sinexd`. This crate knows no source or derivation by name.
//!
//! SQL is checked at compile time against a live development database with
//! `sqlx::query!`; there is no offline cache.
pub mod admission;
mod admission_context;

/// The most earlier outputs one transaction archives when a key's outputs
/// are replaced. A derivation's batch archives more in transactions before
/// its own; a producer's replacement that would archive more is refused.
pub const ARCHIVED_PER_TRANSACTION: usize = 4096;
pub use admission_context::{AdmissionContext, AdmissionTransaction};
pub mod backup;
pub mod bindings;
pub mod blobs;
pub mod commit_log;
pub mod confirmed;
pub mod copy_text;
pub mod coverage;
pub mod derivations;
pub mod diagnostics;
pub mod event_row;
pub mod failure;
mod held_keys;
pub use held_keys::{HeldKeys, Holds};
mod admission_copy;
mod key_outputs;
pub mod lifecycle;
pub mod live;
mod live_intervals;
pub mod material_bytes;
pub mod payloads;
pub mod positions;
pub mod privacy;
pub mod producer_reads;
pub mod query;
pub mod read_models;
mod reads;
pub mod registry;
pub mod replay;
pub mod requests;
pub mod runs;
pub mod sealed;
pub mod signals;
pub mod snapshot;
pub mod source_declarations;
pub mod stages;
mod status_readings;
pub mod store_secret;
pub mod telemetry;
pub mod vectors;
pub mod waiting_histories;
pub mod writer_lock;

pub use admission::{
    ComputedKey, DerivedScope, DirtyKeys, KeyInput, NoDerivations, Outcome, ReadMark, RefusedInput,
    RefusedWork,
};
pub use blobs::Blobs;
pub use blobs::Verified;
/// The connection the store's reads take, for crates that call them without
/// depending on the database driver.
pub use sqlx::PgConnection as Connection;

/// The payload bytes one page of events reads at most, measured as JSON text
/// ([`payload_bytes`]). Pages of events are bounded by count and by size
/// together, so a run of large payloads (a notification carrying its image)
/// never fills memory; a page always holds its first event, however large.
pub const PAGE_BYTES: i64 = 8 << 20;

/// The length of a payload as compact JSON text, measured on the value
/// already read, so a page's byte bound costs no second read of its payloads.
pub fn payload_bytes(payload: &serde_json::Value) -> i64 {
    struct Length(i64);
    impl std::io::Write for Length {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 = self.0.saturating_add(bytes.len() as i64);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut length = Length(0);
    serde_json::to_writer(&mut length, payload).expect("a JSON value always serializes");
    length.0
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Query(#[from] sinex_query::QueryError),
    #[error(transparent)]
    Schema(#[from] sinex_schema::Error),
    #[error(transparent)]
    Database(#[from] sqlx::Error),
    #[error(transparent)]
    Blob(#[from] hashed_blobs::Error),
    #[error("{0}")]
    Invalid(String),
    #[error("{0}")]
    InvalidCitation(String),
    #[error("material and event sources differ or the historical material source is unknown")]
    MaterialSource,
    #[error("a live reading identity is already in use outside the offered key")]
    KeyOwnership,
    #[error("{0}")]
    PrivacyChangeRefused(String),
    #[error("current grants do not permit this lifecycle selection or its effects")]
    LifecycleGrant,
    #[error("a producer may move only readings, materials and operations it produced")]
    LifecycleOwner,
    /// A named record (an event, an operation, a rule) that does not exist
    /// or is not visible to the caller.
    #[error("{0}")]
    NotFound(String),
    #[error("request identity was already used with different arguments")]
    RequestConflict,
    #[error("query result changed; start the query again")]
    StaleCursor,
    /// A derived batch would archive more previous outputs than its scope
    /// allows one transaction: these. Nothing was written; the caller
    /// archives them in earlier transactions and submits the batch again.
    #[error("the batch would archive {} previous outputs; archive them first", .0.len())]
    ArchiveFirst(Vec<uuid::Uuid>),
    /// The signal checkpoint moved since it was read.
    #[error("watch checkpoint changed; evaluate the committed state again")]
    StaleCheckpoint,
    #[error(
        "{0}: its class is sealed, so it must be sealed where its material is stored; it arrived unsealed"
    )]
    Unsealed(String),
    /// The segment file is longer than this database's committed end and the
    /// extra bytes cannot be shown to be an interrupted append of this database.
    #[error(
        "{segment} holds {length} bytes but this database has committed only {committed} of them; {reason}. \
         Sinex refuses to start rather than cut bytes that may exist nowhere else. \
         Start Sinex with the database this store belongs to, or restore the segment prefix that matches this database. \
         Only if this database is certainly the newest one that wrote the store are the extra bytes an interrupted append; \
         truncation is irreversible, so first copy the segment elsewhere, then `truncate -s {committed} {segment}` removes them"
    )]
    SegmentAhead {
        segment: std::path::PathBuf,
        length: u64,
        committed: u64,
        reason: &'static str,
    },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl From<std::io::Error> for Error {
    fn from(error: std::io::Error) -> Self {
        Self::Blob(error.into())
    }
}

#[cfg(test)]
#[path = "../tests/support/materials.rs"]
mod fixtures;
