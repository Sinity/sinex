//! The drain: everything around `Parser::parse`.
use crate::RecordResult;
use crate::{Parser, RecordError, RecordShape};
use serde_json::Value;
use sinex_model::event_types::capture::Gap;
use sinex_model::{
    Class, Manifest, MaterialId, Member, Origin, Payloads, ReadingOrder, RecordLocation,
    RecordOutcome,
};
use std::collections::HashMap;

/// Batch size bounds. The event limit also bounds record outcomes, so
/// runs of one-byte headers cannot fill memory. A record too large
/// for a normal batch goes alone in a batch of one. Records sharing a byte
/// end stay together because one byte checkpoint cannot distinguish them.
/// No valid record is refused.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub max_events: usize,
    pub max_bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_events: 10_000,
            max_bytes: 16 << 20,
        }
    }
}

/// Random-access stored records. Implementations keep their verified reader
/// open.
pub trait RecordRead: Send + Sync {
    fn length(&self) -> u64;
    fn read_exact_at(&self, start: u64, bytes: &mut [u8]) -> std::io::Result<()>;
}

/// Borrowed record storage. File reads hold only the current decoded record.
pub enum RecordBytes<'a> {
    Slice(&'a [u8]),
    File(&'a std::fs::File),
    Reader(&'a dyn RecordRead),
}

impl<'a> From<&'a [u8]> for RecordBytes<'a> {
    fn from(bytes: &'a [u8]) -> Self {
        Self::Slice(bytes)
    }
}

impl<'a> RecordBytes<'a> {
    /// A bounded view of a record, including records larger than the part target.
    pub fn reader(&self, start: usize, end: usize) -> std::io::Result<Box<dyn std::io::Read + '_>> {
        if start > end {
            return Err(std::io::Error::other("invalid record range"));
        }
        match self {
            Self::Slice(bytes) => {
                Ok(Box::new(bytes.get(start..end).ok_or_else(|| {
                    std::io::Error::other("record range exceeds material")
                })?))
            }
            Self::File(file) => Ok(Box::new(RecordRange {
                source: RangeSource::File(file),
                at: start as u64,
                end: end as u64,
            })),
            Self::Reader(reader) => Ok(Box::new(RecordRange {
                source: RangeSource::Stored(*reader),
                at: start as u64,
                end: end as u64,
            })),
        }
    }
    pub fn record(&self, start: usize, end: usize) -> std::io::Result<std::borrow::Cow<'a, [u8]>> {
        match self {
            Self::Slice(bytes) => bytes
                .get(start..end)
                .map(std::borrow::Cow::Borrowed)
                .ok_or_else(|| std::io::Error::other("record range exceeds material")),
            Self::File(file) => {
                use std::os::unix::fs::FileExt;
                let mut bytes = vec![
                    0;
                    end.checked_sub(start).ok_or_else(|| std::io::Error::other(
                        "invalid record range"
                    ))?
                ];
                file.read_exact_at(&mut bytes, start as u64)?;
                Ok(std::borrow::Cow::Owned(bytes))
            }
            Self::Reader(reader) => {
                let mut bytes = vec![
                    0;
                    end.checked_sub(start).ok_or_else(|| std::io::Error::other(
                        "invalid record range"
                    ))?
                ];
                reader.read_exact_at(start as u64, &mut bytes)?;
                Ok(std::borrow::Cow::Owned(bytes))
            }
        }
    }
}

enum RangeSource<'a> {
    File(&'a std::fs::File),
    Stored(&'a dyn RecordRead),
}
struct RecordRange<'a> {
    source: RangeSource<'a>,
    at: u64,
    end: u64,
}
impl std::io::Read for RecordRange<'_> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let count = out.len().min(self.end.saturating_sub(self.at) as usize);
        if count == 0 {
            return Ok(0);
        }
        match self.source {
            RangeSource::File(file) => {
                use std::os::unix::fs::FileExt;
                file.read_exact_at(&mut out[..count], self.at)?;
            }
            RangeSource::Stored(reader) => reader.read_exact_at(self.at, &mut out[..count])?,
        }
        self.at += count as u64;
        Ok(count)
    }
}
struct DigestRead<R> {
    reader: R,
    hash: blake3::Hasher,
    blank: bool,
    bytes: u64,
}
impl<R: std::io::Read> std::io::Read for DigestRead<R> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let count = self.reader.read(out)?;
        self.hash.update(&out[..count]);
        self.blank &= out[..count]
            .iter()
            .all(|byte| *byte == b' ' || *byte == b'\n');
        self.bytes += count as u64;
        Ok(count)
    }
}

pub struct DrainInput<'a> {
    pub source: &'a str,
    pub class: Class,
    pub material: MaterialId,
    /// Record bytes borrowed from memory or an owned temporary file.
    pub bytes: RecordBytes<'a>,
    /// Framed records: byte ranges within `bytes`, in order.
    pub records: &'a [(usize, usize)],
    /// The carried state before the first record.
    pub carry: Value,
    /// Which of two readings is newer, by the record's offset.
    pub reading_order: &'a (dyn Fn(usize) -> ReadingOrder + Sync),
    pub limits: Limits,
    /// The material's manifest. Its members (archive member streams,
    /// directory snapshots) tell each record which member it is in.
    pub manifest: &'a Manifest,
}

impl DrainInput<'_> {
    fn location(&self, start: usize) -> RecordLocation {
        RecordLocation {
            material: self.material,
            record_offset: start as u64,
        }
    }
}

/// What a parser may know about where its record came from.
#[derive(Clone, Copy, Debug)]
pub struct RecordContext<'a> {
    /// The same material and byte offset used for the record's outcomes.
    /// A parser may retain this in carry to cite an earlier record.
    pub location: Option<RecordLocation>,
    pub manifest: &'a Manifest,
    /// The manifest's member containing this record, if the material is made
    /// of members.
    pub member: Option<&'a Member>,
}

static NO_MANIFEST: std::sync::LazyLock<Manifest> = std::sync::LazyLock::new(Manifest::default);

impl RecordContext<'static> {
    /// A record read outside any material (a test, a live line).
    pub fn none() -> Self {
        Self {
            location: None,
            manifest: &NO_MANIFEST,
            member: None,
        }
    }
}

impl RecordContext<'_> {
    /// A moved file is a new reading even when its bytes are unchanged.
    /// Bundle offsets are excluded: packing files must not change a reading.
    pub fn hash_with_path(&self, bytes_hash: blake3::Hash) -> blake3::Hash {
        let Some(path) = self.path() else {
            return bytes_hash;
        };
        let mut hash = blake3::Hasher::new();
        hash.update(b"record path\0");
        hash.update(bytes_hash.as_bytes());
        hash.update(path.as_bytes());
        let path_bytes = self
            .member
            .and_then(|member| member.details.get("native_path_bytes"))
            .unwrap_or_else(|| self.manifest.detail("native_path_bytes"));
        if let Some(path_bytes) = path_bytes.as_str() {
            hash.update(b"\0native_path_bytes\0");
            hash.update(path_bytes.as_bytes());
        }
        if let Some(node) = self.member.and_then(|member| member.node.as_ref()) {
            hash.update(b"\0file node\0");
            // Reading changes access time; packing chooses attribute offsets.
            let mut facts = node.clone();
            facts.atime_ns.clear();
            for attribute in &mut facts.extended_attributes {
                attribute.value_at = 0;
            }
            hash.update(&serde_json::to_vec(&facts).expect("file node serializes"));
        }
        hash.finalize()
    }

    /// The member's path, or the material's own `path`.
    pub fn path(&self) -> Option<&str> {
        self.member
            .map(|m| m.path.as_str())
            .or(self.manifest.path.as_deref())
    }
}

/// One batch's worth of drained records.
#[derive(Debug)]
pub struct DrainOutput {
    pub outcomes: Vec<RecordOutcome>,
    /// Byte end (within the material) of the last record in this chunk.
    pub end: usize,
    /// Carried state after the last record in this chunk.
    pub carry: Value,
    pub events: usize,
    pub failures: usize,
}

/// Parse every framed record, in order, into chunks bounded by `limits`.
/// Collects [`Drainer`]; callers that admit chunks as they come use the
/// drainer directly, so memory holds one chunk, not a whole material's.
pub fn drain<P: Parser>(
    parser: &P,
    input: DrainInput<'_>,
) -> Result<Vec<DrainOutput>, RecordError> {
    Drainer::new(parser, input)?.collect()
}

struct Parsed<P: Parser> {
    payloads: Vec<P::Payload>,
    next: P::Carry,
    hash: blake3::Hash,
}

/// A record parsed but not yet placed: it did not fit the chunk being
/// closed, so it opens the next one.
struct Pending<C> {
    outcome: RecordOutcome,
    size: usize,
    events: usize,
    end: usize,
    carry_after: C,
}

/// The drain as an iterator: each `next` parses records until a chunk is
/// full (by `limits`) and returns it. The chunk's carry is the state after
/// its last record, so a resume from any chunk's cursor is exact.
pub struct Drainer<'a, P: Parser> {
    parser: &'a P,
    input: DrainInput<'a>,
    manifest: std::borrow::Cow<'a, Manifest>,
    next: usize,
    carry: P::Carry,
    pending: Option<Pending<P::Carry>>,
    finished: bool,
    emitted: bool,
}

impl<'a, P: Parser> Drainer<'a, P> {
    pub fn new(parser: &'a P, input: DrainInput<'a>) -> Result<Self, RecordError> {
        let length = match &input.bytes {
            RecordBytes::Slice(bytes) => bytes.len() as u64,
            RecordBytes::File(file) => file.metadata().record("temporary material file")?.len(),
            RecordBytes::Reader(reader) => reader.length(),
        };
        if input
            .records
            .iter()
            .any(|&(start, end)| start > end || end as u64 > length)
        {
            return Err(RecordError::new("record range exceeds material"));
        }
        crate::drivers::dir_snapshot::validate_records(input.manifest, input.records)?;
        let carry: P::Carry = if input.carry.is_null()
            || crate::drivers::export_archive::starts_csv_member(input.manifest, input.records)
        {
            P::Carry::default()
        } else {
            serde_json::from_value(input.carry.clone())
                .record("stored parser carry does not decode")?
        };
        let manifest = document_metadata(input.manifest, &input.bytes)?;
        Ok(Self {
            parser,
            input,
            manifest,
            next: 0,
            carry,
            pending: None,
            finished: false,
            emitted: false,
        })
    }

    fn parse_one<'r>(
        &self,
        start: usize,
        decode: impl FnOnce() -> Result<(P::Record<'r>, blake3::Hash), RecordError>,
    ) -> Result<Parsed<P>, RecordError> {
        let context = RecordContext {
            location: Some(self.input.location(start)),
            manifest: &self.manifest,
            member: self.manifest.member_at(start),
        };
        if crate::drivers::dir_snapshot::is_directory(context.manifest)
            && let Some(reason) = context
                .member
                .and_then(|member| member.details.get("read_error"))
                .and_then(Value::as_str)
        {
            return Err(RecordError::new(format!(
                "{}: {reason}",
                context.path().unwrap_or_default()
            )));
        }
        // Decoding and revision rules belong to the parser too. A panic
        // fails this record rather than admitting it with a different hash.
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let (record, raw_hash) = decode()?;
            let (payloads, next) = self.parser.parse(&record, &self.carry, &context)?;
            let hash = self
                .parser
                .contextualize_hash(record.revision(raw_hash, P::VOLATILE), &context);
            Ok(Parsed {
                payloads,
                next,
                hash,
            })
        }))
        .unwrap_or_else(|panic| {
            let message = panic
                .downcast_ref::<&str>()
                .map(|s| s.to_string())
                .or_else(|| panic.downcast_ref::<String>().cloned())
                .unwrap_or_else(|| "parser panicked".into());
            Err(RecordError::new(format!("parser panicked: {message}")))
        })
    }

    // A blank range was framed, even when it supplies no parser input.
    // Count it like a header and checkpoint its end with unchanged carry.
    fn blank_outcome(&self, start: usize) -> RecordOutcome {
        RecordOutcome::Events {
            location: Some(self.input.location(start)),
            events: vec![],
        }
    }

    fn streamed_outcome(
        &mut self,
        start: usize,
        end: usize,
    ) -> std::io::Result<(RecordOutcome, usize)> {
        let mut input = self.input.bytes.reader(start, end)?;
        let mut length = (end - start) as u64;
        if let Some(sparse) =
            crate::drivers::dir_snapshot::Sparse::at(self.input.manifest, start, length)
                .map_err(|error| std::io::Error::other(error.0))?
        {
            length = sparse.size;
            input = Box::new(sparse.reader(input));
        }
        let mut reader = std::io::BufReader::with_capacity(
            length.clamp(1, 65536) as usize,
            DigestRead {
                reader: input,
                hash: blake3::Hasher::new(),
                blank: true,
                bytes: 0,
            },
        );
        let parsed = self.parse_one(start, || {
            let record = <P::Record<'_> as RecordShape>::decode_reader(&mut reader)?;
            if reader.get_ref().bytes != length {
                return Err(RecordError::new("decoder left record bytes unread"));
            }
            Ok((record, reader.get_ref().hash.finalize()))
        });
        // A failed decode can stop before EOF. Finish the bounded read for blank classification and IO faults.
        std::io::copy(&mut reader, &mut std::io::sink())?;
        if !P::READS_BLANK_RECORDS
            && !crate::drivers::dir_snapshot::is_directory(self.input.manifest)
            && reader.get_ref().blank
            && reader.get_ref().bytes > 0
        {
            return Ok((self.blank_outcome(start), end - start));
        }
        drop(reader);
        Ok((
            self.finish_outcome(parsed, start),
            length.try_into().unwrap_or(usize::MAX),
        ))
    }

    /// A gap that capture recorded, cited at the record at `start`.
    fn gap_outcome(
        &self,
        gap: Result<Gap, String>,
        start: usize,
        output_index: u64,
        hash: blake3::Hash,
    ) -> RecordOutcome {
        let location = self.input.location(start);
        let event = gap.and_then(|gap| {
            gap.build(
                self.input.source,
                Origin::Record {
                    location,
                    output_index,
                },
                (self.input.reading_order)(start),
                *hash.as_bytes(),
                self.input.class,
            )
            .map_err(|e| e.to_string())
        });
        match event {
            Ok(event) => RecordOutcome::Events {
                location: Some(location),
                events: vec![event],
            },
            Err(reason) => RecordOutcome::Failure { location, reason },
        }
    }

    /// The gap of the file this one replaced. It stands beside the outcome
    /// of the first record, whatever that is; a read that resumes after the
    /// first record has already given it.
    fn left_file(&self) -> Option<(usize, RecordOutcome)> {
        if self.emitted || self.next != 0 {
            return None;
        }
        let start = self.input.records.first().map_or(0, |&(start, _)| start);
        let gap = crate::drivers::append_file::left_gap(self.input.manifest, self.input.source)?;
        let gap = match gap {
            Ok((record, _)) if record != start => return None,
            gap => gap.map(|(_, gap)| gap),
        };
        let detail = self
            .input
            .manifest
            .details
            .get("left")
            .map(ToString::to_string);
        let hash = blake3::hash(detail.unwrap_or_default().as_bytes());
        Some((start, self.gap_outcome(gap, start, BESIDE_RECORD, hash)))
    }

    fn finish_outcome(
        &mut self,
        parsed: Result<Parsed<P>, RecordError>,
        start: usize,
    ) -> RecordOutcome {
        let input = &self.input;
        let location = input.location(start);
        match parsed {
            Ok(Parsed {
                payloads,
                next,
                hash,
            }) => {
                self.carry = next;
                let order = (input.reading_order)(start);
                let mut events = Vec::with_capacity(payloads.len());
                let mut failure = None;
                for (i, payload) in payloads.iter().enumerate() {
                    let output_index = match u64::try_from(i) {
                        Ok(o) => o,
                        Err(_) => {
                            failure = Some("record output ordinal exceeds u64".to_string());
                            break;
                        }
                    };
                    match payload.build(
                        input.source,
                        Origin::Record {
                            location,
                            output_index,
                        },
                        order,
                        *hash.as_bytes(),
                        input.class,
                    ) {
                        Ok(event) => events.push(event),
                        Err(e) => {
                            failure = Some(e.to_string());
                            break;
                        }
                    }
                }
                if failure.is_none() {
                    failure = conflicting_outputs(&events);
                }
                match failure {
                    Some(reason) => {
                        self.carry = self.parser.failed_record(&self.carry);
                        RecordOutcome::Failure { location, reason }
                    }
                    None => RecordOutcome::Events {
                        location: Some(location),
                        events,
                    },
                }
            }
            Err(e) => {
                self.carry = self.parser.failed_record(&self.carry);
                RecordOutcome::Failure {
                    location,
                    reason: e.0,
                }
            }
        }
    }
}

/// Two outputs of one record that share a kind and key but differ would
/// keep only one of them: admission takes a key as one observation. The
/// record fails, naming the key, so the parser's identity is fixed instead
/// of a reading silently lost. Equal outputs are one observation twice.
fn conflicting_outputs(events: &[sinex_model::Event]) -> Option<String> {
    let mut seen: HashMap<(&str, &sinex_model::EquivalenceKey), &Value> = HashMap::new();
    for event in events {
        let Some(key) = &event.equivalence_key else {
            continue;
        };
        match seen.entry((&event.event_type, key)) {
            std::collections::hash_map::Entry::Occupied(earlier)
                if *earlier.get() != &event.payload =>
            {
                return Some(format!(
                    "two different {} outputs share the key {}",
                    event.event_type, key.0
                ));
            }
            std::collections::hash_map::Entry::Occupied(_) => {}
            std::collections::hash_map::Entry::Vacant(slot) => {
                slot.insert(&event.payload);
            }
        }
    }
    None
}

/// Defaults are read from the opened material, so a sealed member's contents
/// never have to be copied into its stored manifest.
fn document_metadata<'a>(
    manifest: &'a Manifest,
    bytes: &RecordBytes<'_>,
) -> Result<std::borrow::Cow<'a, Manifest>, RecordError> {
    let Some(ranges) = manifest.details.get("file_metadata_ranges") else {
        return Ok(std::borrow::Cow::Borrowed(manifest));
    };
    let ranges: std::collections::BTreeMap<String, (usize, usize)> =
        serde_json::from_value(ranges.clone()).record("invalid document metadata index")?;
    let mut defaults = serde_json::Map::new();
    for (key, (start, end)) in ranges {
        let raw = bytes
            .record(start, end)
            .record("read document metadata range")?;
        let value = serde_json::from_slice(&raw).record("read document metadata")?;
        defaults.insert(key, value);
    }
    let mut opened = manifest.clone();
    opened
        .details
        .insert("file_metadata".into(), Value::Object(defaults));
    Ok(std::borrow::Cow::Owned(opened))
}

fn empty_chunk() -> DrainOutput {
    DrainOutput {
        outcomes: Vec::new(),
        end: 0,
        carry: Value::Null,
        events: 0,
        failures: 0,
    }
}

/// The output index of an event beside a record's own, which count from zero.
const BESIDE_RECORD: u64 = u32::MAX as u64;

fn place(chunk: &mut DrainOutput, outcome: RecordOutcome, events: usize, end: usize) {
    if matches!(outcome, RecordOutcome::Failure { .. }) {
        chunk.failures += 1;
    }
    chunk.events += events;
    chunk.outcomes.push(outcome);
    chunk.end = end;
}

impl<P: Parser> Iterator for Drainer<'_, P> {
    type Item = Result<DrainOutput, RecordError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }
        let mut current = empty_chunk();
        let mut bytes_in_chunk = 0usize;
        // The carry after the chunk's last record. Serialized once per chunk,
        // not per record, so a growing carry costs nothing per record.
        let mut chunk_carry: Option<P::Carry> = None;
        if let Some((start, outcome)) = self.left_file() {
            place(&mut current, outcome, 1, start);
            chunk_carry = Some(self.carry.clone());
        }
        if let Some(p) = self.pending.take() {
            place(&mut current, p.outcome, p.events, p.end);
            bytes_in_chunk = p.size;
            chunk_carry = Some(p.carry_after);
        }
        while let Some(&(start, end)) = self.input.records.get(self.next) {
            self.next += 1;
            let (outcome, size) = if <P::Record<'_> as RecordShape>::STREAMING
                && (!matches!(&self.input.bytes, RecordBytes::Slice(_))
                    || crate::drivers::dir_snapshot::is_directory(self.input.manifest))
                // Spool records are single lines, read whole so a gap record
                // is recognised before any parser decodes it.
                && !crate::drivers::live_stream::is_spool(self.input.manifest)
            {
                match self.streamed_outcome(start, end) {
                    Ok(outcome) => outcome,
                    Err(error) => {
                        self.finished = true;
                        return Some(Err(RecordError::new(format!(
                            "read record {start}..{end}: {error}"
                        ))));
                    }
                }
            } else {
                let raw = match self.input.bytes.record(start, end) {
                    Ok(raw) => raw,
                    Err(error) => {
                        self.finished = true;
                        return Some(Err(RecordError::new(format!(
                            "read record {start}..{end}: {error}"
                        ))));
                    }
                };
                let raw = match crate::drivers::dir_snapshot::decode_record(
                    self.input.manifest,
                    start,
                    raw,
                ) {
                    Ok(raw) => raw,
                    Err(error) => {
                        self.finished = true;
                        return Some(Err(error));
                    }
                };
                let size = raw.len();
                let spool = crate::drivers::live_stream::is_spool(self.input.manifest);
                let wrapped = spool && !self.input.manifest.details.contains_key("received_ns");
                if !P::READS_BLANK_RECORDS
                    && !spool
                    && !crate::drivers::dir_snapshot::is_directory(self.input.manifest)
                    && is_blank(&raw)
                {
                    (self.blank_outcome(start), size)
                } else if wrapped
                    && raw.ends_with(b"\n")
                    && let Some(gap) =
                        crate::drivers::live_stream::spooled_gap(&raw, self.input.source)
                {
                    (self.gap_outcome(gap, start, 0, blake3::hash(&raw)), size)
                } else {
                    let parsed = self.parse_one(start, || {
                        if wrapped && !raw.ends_with(b"\n") {
                            return Err(RecordError::new(
                                "incomplete record in a closed spool segment",
                            ));
                        }
                        let received = if spool {
                            crate::drivers::live_stream::received_at(self.input.manifest, start)?
                        } else {
                            None
                        };
                        let hash = match received {
                            Some(at) => blake3::Hasher::new()
                                .update(&at.unix_ns().to_le_bytes())
                                .update(&raw)
                                .finalize(),
                            None => blake3::hash(&raw),
                        };
                        Ok((
                            <P::Record<'_> as RecordShape>::decode_in(&raw, received)?,
                            hash,
                        ))
                    });
                    (self.finish_outcome(parsed, start), size)
                }
            };
            let events = match &outcome {
                RecordOutcome::Events { events, .. } => events.len(),
                RecordOutcome::Failure { .. } => 0,
            };
            // A byte checkpoint must cover every record ending there.
            let full = !current.outcomes.is_empty()
                && end != current.end
                && (current.events + events > self.input.limits.max_events
                    || current.outcomes.len() >= self.input.limits.max_events
                    || bytes_in_chunk.saturating_add(size) > self.input.limits.max_bytes);
            if full {
                // The closed chunk ends at the previous record; this record
                // opens the next one.
                self.pending = Some(Pending {
                    outcome,
                    size,
                    events,
                    end,
                    carry_after: self.carry.clone(),
                });
                current.carry =
                    serde_json::to_value(chunk_carry.as_ref().expect("a placed record"))
                        .expect("carry serializes");
                self.emitted = true;
                return Some(Ok(current));
            }
            place(&mut current, outcome, events, end);
            chunk_carry = Some(self.carry.clone());
            bytes_in_chunk = bytes_in_chunk.saturating_add(size);
        }
        self.finished = true;
        if !current.outcomes.is_empty() || !self.emitted {
            current.carry = serde_json::to_value(&self.carry).expect("carry serializes");
            self.emitted = true;
            return Some(Ok(current));
        }
        None
    }
}

fn is_blank(raw: &[u8]) -> bool {
    !raw.is_empty() && raw.iter().all(|b| *b == b' ' || *b == b'\n')
}

#[cfg(test)]
mod tests;
