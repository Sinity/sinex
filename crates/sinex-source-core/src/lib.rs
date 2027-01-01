//! The source framework. Every source goes through the same four steps: plan
//! (what to read, with which parser), acquire (store exact bytes as materials),
//! parse (bytes to events with record locations), admit.
//!
//! A *driver* obtains bytes and frames them for one input shape, written once
//! and shared by every source of that shape. A *parser* maps one framed record
//! to its events and never reads files, networks or clocks. The *drain* owns
//! everything around `parse`: record_offsets, output numbering, catching a panic as a
//! failure for that record, record hashes, carried state, and building the
//! batch with the new cursor. A parser cannot drop or mislabel a record,
//! because it never sees the bookkeeping.
pub mod binding;
pub mod capture;
pub mod discovery;
pub mod drain;
pub mod drivers;
pub mod input;
pub mod markup;
pub mod nats;
pub mod registry;
pub mod sampling;
#[cfg(feature = "archives")]
pub mod shared_pass;
pub mod stage;

/// Sampled at each observation. Monotonic scheduling stays independent.
pub type Clock = fn() -> sinex_model::Timestamp;

pub use binding::{Binding, BindingKey, InputFormat, Reader, Reading, Settings, StoredMaterial};
pub use drain::{DrainInput, DrainOutput, Drainer, Limits, RecordContext, drain};
pub use drivers::{Acquired, DriverError, MaterialSink};
pub use registry::{DeclaredSource, Expectation, Framer, Intake, Shape, Source, SourceSpec};

use serde::{Serialize, de::DeserializeOwned};
use sinex_model::Payloads;

/// Why one record could not be read. Becomes a failure row; the bytes stay in
/// the material, so a retry is a replay of exactly those bytes.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct RecordError(pub String);

impl RecordError {
    pub fn new(reason: impl Into<String>) -> Self {
        Self(reason.into())
    }
}

/// `Option` gives the reason alone; `Result` gives "reason: cause".
pub trait RecordResult<T> {
    fn record(self, reason: &'static str) -> Result<T, RecordError>;
    fn record_with(self, reason: impl FnOnce() -> String) -> Result<T, RecordError>;
}

impl<T> RecordResult<T> for Option<T> {
    fn record(self, reason: &'static str) -> Result<T, RecordError> {
        self.ok_or_else(|| RecordError::new(reason))
    }
    fn record_with(self, reason: impl FnOnce() -> String) -> Result<T, RecordError> {
        self.ok_or_else(|| RecordError::new(reason()))
    }
}

impl<T, E: std::fmt::Display> RecordResult<T> for Result<T, E> {
    fn record(self, reason: &'static str) -> Result<T, RecordError> {
        self.map_err(|cause| RecordError::new(format!("{reason}: {cause}")))
    }
    fn record_with(self, reason: impl FnOnce() -> String) -> Result<T, RecordError> {
        self.map_err(|cause| RecordError::new(format!("{}: {cause}", reason())))
    }
}

/// How a framed record's bytes become the parser's input.
pub trait RecordShape<'a>: Sized {
    /// Owned shapes can decode from a bounded stream; borrowed shapes keep their parser input.
    const STREAMING: bool = false;
    fn decode_reader(_reader: &mut dyn std::io::Read) -> Result<Self, RecordError> {
        Err(RecordError::new("record shape requires borrowed bytes"))
    }
    fn decode(raw: &'a [u8]) -> Result<Self, RecordError>;

    /// A native capture stores its receipt time alongside the record bytes.
    fn decode_in(
        raw: &'a [u8],
        _received: Option<sinex_model::Timestamp>,
    ) -> Result<Self, RecordError> {
        Self::decode(raw)
    }

    /// Consume the decoded record after parsing, so the format can exclude
    /// volatile fields without copying them or changing the parser's input.
    fn revision(self, bytes: blake3::Hash, _volatile: &[&str]) -> blake3::Hash {
        bytes
    }
}

/// A line or other raw byte record.
impl<'a> RecordShape<'a> for &'a [u8] {
    fn decode(raw: &'a [u8]) -> Result<Self, RecordError> {
        Ok(raw)
    }
}

/// A JSON object record: a row from a database, an item from an API.
impl<'a> RecordShape<'a> for serde_json::Map<String, serde_json::Value> {
    const STREAMING: bool = true;
    fn decode_reader(reader: &mut dyn std::io::Read) -> Result<Self, RecordError> {
        serde_json::from_reader(reader).record("record is not a JSON object")
    }
    fn decode(raw: &'a [u8]) -> Result<Self, RecordError> {
        serde_json::from_slice(raw).record("record is not a JSON object")
    }

    fn revision(mut self, bytes: blake3::Hash, volatile: &[&str]) -> blake3::Hash {
        if volatile.is_empty() {
            return bytes;
        }
        // Export and scan heads were admitted with preserve_order removal:
        // each removed slot takes the last field, in declaration order.
        for field in volatile {
            self.swap_remove(*field);
        }
        let mut hash = blake3::Hasher::new();
        serde_json::to_writer(&mut hash, &self).expect("JSON objects serialize");
        hash.finalize()
    }
}

/// A source's parser.
pub trait Parser: Send + Sync + 'static {
    /// The framed record: a line, a JSON row, an archive member's record.
    type Record<'a>: RecordShape<'a>;
    /// State carried from one record to the next (a multi-line command, an IRC
    /// nick). Saved with the cursor so a restart resumes exactly.
    type Carry: Default + Clone + Serialize + DeserializeOwned + Send + 'static;
    /// One typed payload, or an enum over several (see `Payloads`).
    type Payload: Payloads;

    /// Empty file records still describe captured documents.
    const READS_BLANK_RECORDS: bool = false;

    /// Fields left out of the record hash because they change without the
    /// record changing (a last-seen time).
    const VOLATILE: &'static [&'static str] = &[];

    /// Include material facts that distinguish readings, such as a path.
    fn contextualize_hash(&self, hash: blake3::Hash, _context: &RecordContext<'_>) -> blake3::Hash {
        hash
    }

    /// State after a record could not be read. Parsers tracking continuity
    /// drop what they knew; other parsers keep their carried context.
    /// This state commits only with the record failure and its cursor.
    fn failed_record(&self, carry: &Self::Carry) -> Self::Carry {
        carry.clone()
    }

    /// Map one framed record to its events. `context` is the record's
    /// material: its manifest and, for a material made of several members
    /// (an archive's member stream, a directory snapshot), the member the
    /// record is in. Most parsers ignore it; those that need a file's path or
    /// a member's name read it here.
    fn parse(
        &self,
        record: &Self::Record<'_>,
        carry: &Self::Carry,
        context: &RecordContext<'_>,
    ) -> Result<(Vec<Self::Payload>, Self::Carry), RecordError>;
}

/// A parser whose records do not carry state to the next record.
pub trait StatelessParser: Send + Sync + 'static {
    type Record<'a>: RecordShape<'a>;
    type Payload: Payloads;
    const READS_BLANK_RECORDS: bool = false;
    const VOLATILE: &'static [&'static str] = &[];
    fn contextualize_hash(&self, hash: blake3::Hash, _context: &RecordContext<'_>) -> blake3::Hash {
        hash
    }
    fn parse(
        &self,
        record: &Self::Record<'_>,
        context: &RecordContext<'_>,
    ) -> Result<Vec<Self::Payload>, RecordError>;
}

pub struct Stateless<P>(pub P);

impl<P: StatelessParser> Parser for Stateless<P> {
    type Record<'a> = P::Record<'a>;
    type Carry = ();
    type Payload = P::Payload;
    const READS_BLANK_RECORDS: bool = P::READS_BLANK_RECORDS;
    const VOLATILE: &'static [&'static str] = P::VOLATILE;
    fn contextualize_hash(&self, hash: blake3::Hash, context: &RecordContext<'_>) -> blake3::Hash {
        self.0.contextualize_hash(hash, context)
    }
    fn parse(
        &self,
        record: &Self::Record<'_>,
        _: &(),
        context: &RecordContext<'_>,
    ) -> Result<(Vec<Self::Payload>, ()), RecordError> {
        Ok((self.0.parse(record, context)?, ()))
    }
}

#[cfg(any(test, feature = "test-support"))]
pub mod test_support;
