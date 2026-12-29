//! `AppendFile`: a file that grows by appending (shell histories, journal
//! exports, logs). An unchanged stat tuple skips the file without reading it,
//! unless the last look came so soon after the file's last change that an edit
//! within the same timestamp tick would not show. Otherwise the bytes before
//! the stored offset are hashed in full: if they still match, only the appended
//! complete records are read, as a new part; if they do not, the file was
//! rewritten and is read again as a new revision. A same-length edit in the
//! middle of a history is a rewrite, never an append and never unchanged.
//! Only a capture's own spool is not hashed again while it grows ([`SameFile`]).
//!
//! A rewritten file (zsh expiring duplicates, an editor saving the whole
//! file) is aligned against the previous revision: records whose bytes the
//! previous revision already contained were read before, and only the others are
//! read as new. The file has no record IDs, so without this every record
//! would come back as a new event at a new location. Records the previous
//! revision contained and the rewrite dropped are reported by where they were read,
//! and become removed-at-source readings, unless the format's writer trims
//! its own file (a shell expiring old history,
//! `Framer::dropped_records_expire`): then nothing is reported and the
//! readings stay.
//!
//! A record a rewrite keeps has its reading where it was first read, in an
//! earlier revision's material, and that is where the reader goes on
//! remembering it: a later rewrite that drops it removes the reading there.
//! The rewrite's own material says so for a restart, in its manifest's `kept`
//! ([`Kept`]): the runs of its bytes whose records were read before, each with
//! the material and offset of the first one's reading. Its `records` names
//! exactly the records read here. Together they account for every framed
//! record, including when all records were kept or all were read here.
//!
//! Where a record ends only when the next begins (the formats whose last
//! record can grow, below), a read window that ends before the end of the
//! file can cut a record, which the framer would take for a whole one. The
//! last record of such a window is left for the next read.
//!
//! Some formats let their last record grow (a log entry that takes
//! continuation lines until the next entry begins). For a framer that says
//! so, the last record is read as it stands and the cursor rests at its
//! start, remembering where it was read and its bytes' hash. When the file
//! grows, that record is looked at again: unchanged, it is passed over;
//! grown or edited, it is read as a new record and the earlier reading is
//! removed, the way a rewrite replaces an edited record.
use super::{Acquired, DriverError, NewMaterial, file_facts_of};
use crate::input::InputAccess;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sinex_model::{InputRef, MaterialId, ObservationFacts, RecordLocation, RevisionChange};
use std::collections::HashMap;
use std::io::{Read, Seek, SeekFrom};
use std::path::PathBuf;

/// File times move in coarse ticks: a look taken this soon after the file's
/// last change cannot tell a same-size edit in the same tick from no change,
/// so the next look hashes instead of trusting the stat tuple.
pub const RACY_NS: i128 = 50_000_000;
/// The most bytes one poll reads past its cursor (more only for a single
/// record longer than this): a file of any size is read in bounded parts.
const PART: u64 = 64 << 20;
mod tail;
pub use tail::AppendTail;

pub use crate::registry::Framer;

pub struct AppendFile {
    pub path: PathBuf,
    pub host: String,
    pub framer: Framer,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cursor {
    pub offset: u64,
    pub size: u64,
    pub mtime_ns: i128,
    pub ctime_ns: i128,
    pub inode: u64,
    /// When the look that wrote this cursor began, in nanoseconds since the
    /// epoch: an unchanged stat tuple counts only if this is well after the
    /// file's last change ([`RACY_NS`]).
    pub looked_ns: i128,
    /// The check of the bytes before `offset` ([`Prefix::digest`]).
    pub window: Option<String>,
    /// A rewrite seen before any of its records was complete; the next material
    /// records it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unrecorded_rewrite: Option<RevisionChange>,
    pub material: Option<MaterialId>,
    pub part_index: u32,
    /// How many bytes of `material` the stored readings cover. A restart
    /// rebuilds the driver's state from those bytes only: the rest of the
    /// material may never have been admitted.
    #[serde(default)]
    pub through: usize,
    /// The bytes the file held when its binding was first seen wait for
    /// acceptance. A rewrite while they wait moves the boundary to the new
    /// revision's end instead of reading the file again.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub history_waits: bool,
    /// The last record read, when its format lets it grow: `offset` rests at
    /// its start so the next read sees it whole again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open_record: Option<OpenRecord>,
    /// Another file took the path, and none of its records was complete yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub left: Option<Left>,
}

/// The file that was followed before another one took its path. What was
/// written to it after the last look is not read.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Left {
    /// How far it was read.
    pub offset: u64,
    /// When the last look at it and the first look at the new file began, in
    /// nanoseconds since the epoch.
    pub looked_ns: i128,
    pub found_ns: i128,
}

/// The manifest detail holding a [`LeftFile`].
const LEFT: &str = "left";

/// A followed file whose end may not have been read, as the material of the
/// file after it records it.
#[derive(Serialize, Deserialize)]
struct LeftFile {
    file: Left,
    /// Where this material's first fresh record starts, 0 without one: the
    /// gap is cited there, once.
    record: usize,
}

/// The time in which records may have been written to a followed file that
/// is no longer at its path, as a gap of `stream` cited at a record offset.
pub(crate) fn left_gap(
    manifest: &sinex_model::Manifest,
    stream: &str,
) -> Option<Result<(usize, sinex_model::event_types::capture::Gap), String>> {
    let left = manifest.details.get(LEFT)?;
    Some(
        LeftFile::deserialize(left)
            .map_err(|e| e.to_string())
            .and_then(|LeftFile { file: left, record }| {
                let at = |ns| sinex_model::Timestamp::from_unix_ns(ns).map_err(|e| e.to_string());
                let start = at(left.looked_ns)?;
                let gap = sinex_model::event_types::capture::Gap {
                    stream: stream.to_owned(),
                    start: Some(start),
                    end: Some(at(left.found_ns)?.max(start)),
                    reason: "replaced".into(),
                    sequence: None,
                };
                Ok((record, gap))
            })
            .map_err(|e| format!("replaced file: {e}")),
    )
}

/// A record that can still grow: where it was read and what its bytes were.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenRecord {
    pub material: MaterialId,
    pub record_offset: u64,
    /// BLAKE3 of the record's bytes as read, in hex.
    pub hash: String,
}

impl OpenRecord {
    fn location(&self) -> RecordLocation {
        RecordLocation {
            material: self.material,
            record_offset: self.record_offset,
        }
    }
}

/// How much of the current revision the state keeps: its newest records, at
/// most this many record bytes and this many records (a record costs about
/// 100 bytes of memory whatever its length, so short lines are bounded by
/// count). A rewrite is aligned against that tail; a record older than it
/// that a rewrite drops is not recognized as read before (rewrites such as a
/// shell's duplicate expiry touch recent history), and one it keeps is read
/// again as a repeat. Bounds the state and a restart's rebuild alike.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TailBounds {
    pub bytes: usize,
    pub records: usize,
}

impl Default for TailBounds {
    fn default() -> Self {
        Self {
            bytes: 16 << 20,
            records: 200_000,
        }
    }
}

/// The records of the current revision's tail, by content hash, with where
/// each record was read: what a rewrite is aligned against. Kept for the
/// life of the source task and rebuilt from the stored materials after a
/// restart ([`AppendState::rebuild`]); bounded by its [`TailBounds`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AppendState {
    bounds: TailBounds,
    records: HashMap<[u8; 32], std::collections::VecDeque<RecordLocation>>,
    /// Every remembered record in reading order, with its length, so the oldest
    /// is dropped first when the tail grows past a bound.
    order: std::collections::VecDeque<([u8; 32], RecordLocation, usize)>,
    bytes: usize,
}

impl AppendState {
    /// An empty state kept within `bounds`.
    pub fn bounded(bounds: TailBounds) -> Self {
        Self {
            bounds,
            ..Self::default()
        }
    }

    /// The state after reading wholly fresh `materials` in order with `framer`.
    pub fn rebuild<'a>(
        materials: impl IntoIterator<Item = (MaterialId, &'a [u8])>,
        framer: Framer,
    ) -> Self {
        let mut state = Self::default();
        for (material, bytes) in materials {
            for (s, e) in framer.frame(bytes).0 {
                state.insert(&bytes[s..e], material, s);
            }
        }
        state
    }

    fn insert(&mut self, record: &[u8], material: MaterialId, record_offset: usize) {
        self.insert_digest(
            *blake3::hash(record).as_bytes(),
            record.len(),
            material,
            record_offset,
        );
    }

    pub(crate) fn insert_digest(
        &mut self,
        hash: [u8; 32],
        length: usize,
        material: MaterialId,
        record_offset: usize,
    ) {
        self.insert_at(
            hash,
            length,
            RecordLocation {
                material,
                record_offset: record_offset as u64,
            },
        );
    }

    /// Remember a record by where its reading is.
    fn insert_at(&mut self, hash: [u8; 32], length: usize, location: RecordLocation) {
        self.records.entry(hash).or_default().push_back(location);
        self.order.push_back((hash, location, length));
        self.bytes = self.bytes.saturating_add(length);
        while self.order.len() > self.bounds.records
            || (self.bytes > self.bounds.bytes && self.order.len() > 1)
        {
            let (hash, _, n) = self.order.pop_front().expect("not empty");
            self.bytes -= n;
            if let Some(locations) = self.records.get_mut(&hash) {
                locations.pop_front();
                if locations.is_empty() {
                    self.records.remove(&hash);
                }
            }
        }
    }

    /// Where an equal record was remembered, consuming one copy of it.
    fn take(&mut self, record: &[u8]) -> Option<RecordLocation> {
        self.records
            .get_mut(blake3::hash(record).as_bytes())?
            .pop_front()
    }

    /// Forget the record read at `location`: its reading was replaced.
    fn forget(&mut self, location: RecordLocation) {
        let Some(at) = self.order.iter().position(|(_, l, _)| *l == location) else {
            return;
        };
        let (hash, _, length) = self.order.remove(at).expect("position is in range");
        self.bytes -= length;
        if let Some(locations) = self.records.get_mut(&hash) {
            locations.retain(|l| *l != location);
            if locations.is_empty() {
                self.records.remove(&hash);
            }
        }
    }

    /// Where the records still remembered were read: after a rewrite is aligned,
    /// the ones it dropped.
    fn remaining(self) -> Vec<RecordLocation> {
        let mut out: Vec<RecordLocation> = self.records.into_values().flatten().collect();
        out.sort_by_key(|l| (l.material, l.record_offset));
        out
    }

    pub fn is_empty(&self) -> bool {
        self.records.values().all(|locations| locations.is_empty())
    }
}

/// What makes the file at the path the one the cursor was taken in, given
/// that the bytes before the cursor are unchanged.
enum SameFile<'a> {
    /// Its inode: another program may put another file at the path.
    Inode,
    /// Nothing more: only capture writes a spool, and a spool restored from a
    /// backup has the bytes read before in new files. A segment only grows,
    /// so the check of those bytes is carried on from the last look and they
    /// are read again only by a new reader or in a new file. A segment cut or
    /// changed in place, which capture never does, leaves no gap.
    Content(
        &'a mut Option<SpoolRead>,
        Option<&'a mut super::live_stream::Index>,
    ),
    /// Nothing: the record the cursor rests at is gone, so the file is read
    /// as a new revision.
    Rewritten,
}

/// The part of a spool segment its reader has read, so that a look at the
/// grown segment does not read it again.
pub(crate) struct SpoolRead {
    inode: u64,
    offset: u64,
    prefix: Prefix,
}

impl AppendFile {
    pub(crate) fn restore_part(
        &self,
        material: &crate::binding::StoredMaterial,
        newer_begins: Option<u64>,
        tail: &mut AppendTail,
    ) -> Result<(u64, bool), DriverError> {
        let reference = &material.reference;
        let id = reference.id;
        let admitted = material.admitted_through()?;
        let prefix = usize::try_from(admitted).map_err(|e| {
            append_error(
                id,
                format!("admitted prefix {admitted} exceeds address space: {e}"),
            )
        })?;
        let begins = reference
            .manifest
            .file_offset
            .filter(|offset| offset.checked_add(reference.length).is_some())
            .ok_or_else(|| append_error(id, "missing or overflowing file range"))?;
        let cutoff = newer_begins
            .map(|newer| {
                newer
                    .checked_sub(begins)
                    .ok_or_else(|| append_error(id, "append parts are out of file order"))
            })
            .transpose()?;
        if material.bytes.length() != reference.length {
            return Err(append_error(
                id,
                "stored bytes disagree with material length",
            ));
        }
        let mut locations = Locations::new(reference)?;
        // A trimmed record's delimiter can follow the committed offset.
        let framed = if self.framer.within_records {
            reference.length
        } else {
            admitted
        };
        let mut through = 0;
        let (records, complete) = super::tail_ranges(
            material.bytes.as_ref(),
            self.framer,
            framed,
            |(start, end)| {
                if start >= prefix {
                    return Ok(None);
                }
                if start < through || end <= start || end > prefix {
                    return Err(append_error(id, "invalid or unordered framed records"));
                }
                through = end;
                let location = locations.record(start, end, self.framer.within_records)?;
                if let Some(cutoff) = cutoff.filter(|&cutoff| (end as u64) > cutoff) {
                    // The next part may read this part's open last record
                    // again, starting at the same file offset.
                    if self.framer.last_record_grows() && start as u64 == cutoff && end == prefix {
                        return Ok(None);
                    }
                    return Err(append_error(id, "append parts overlap a framed record"));
                }
                Ok(Some((start, end, location)))
            },
        )?;
        locations.finish(prefix)?;

        let mut raw = Vec::new();
        for (start, end, location) in records.into_iter().rev() {
            raw.resize(end - start, 0);
            material.bytes.read_exact_at(start as u64, &mut raw)?;
            if !tail.push_raw(location, &raw)? {
                return Ok((begins, false));
            }
        }
        // Nothing in this revision precedes file offset zero. Kept runs
        // already name the readings in earlier revisions.
        Ok((
            begins,
            complete && (begins != 0 || reference.previous_part.is_none()),
        ))
    }

    fn input(&self) -> InputRef {
        InputRef {
            kind: "file".into(),
            locator: self.path.display().to_string(),
            host: self.host.clone(),
        }
    }

    /// The cursor from which only records completed after now are read: the
    /// end of the last record the file's current bytes decide, with the check
    /// of every byte before it. Reads the whole file once and stores nothing.
    /// A trailing record the framer cannot yet decide stays after the
    /// boundary and is read when it completes.
    pub fn follow_from(&self) -> Result<Value, DriverError> {
        self.follow(&InputAccess::Local)
    }

    pub(crate) fn follow(&self, access: &InputAccess) -> Result<Value, DriverError> {
        let mut file = access
            .open(&self.path)
            .map_err(|e| DriverError::file(&self.path, e))?;
        let facts = file_facts_of(&file).map_err(|e| DriverError::file(&self.path, e))?;
        let mut prefix = Prefix::empty();
        let mut offset = 0u64;
        let mut pending = Vec::new();
        loop {
            let read = (&mut file).take(PART).read_to_end(&mut pending)?;
            let (records, consumed) = self.framer.frame(&pending);
            // Until the end of the file is reached the last record may be
            // cut: it is decided with the bytes that follow.
            let consumed = match records.last() {
                Some(&(last, _)) if read > 0 && self.framer.last_record_grows() => last,
                _ => consumed,
            };
            prefix.0.update(&pending[..consumed]);
            offset += consumed as u64;
            pending.drain(..consumed);
            if read == 0 {
                break;
            }
        }
        let after = access
            .open(&self.path)
            .and_then(|f| file_facts_of(&f))
            .map_err(|e| DriverError::file(&self.path, e))?;
        if after.inode != facts.inode
            || after.size != facts.size
            || after.mtime_ns != facts.mtime_ns
            || after.ctime_ns != facts.ctime_ns
        {
            return Err(DriverError::Read(
                "the file changed while its existing records were measured".into(),
            ));
        }
        let size = facts.size.unwrap_or(0);
        Ok(serde_json::to_value(Cursor {
            offset,
            // An undecided trailing record leaves bytes after the boundary,
            // so the next look reads on instead of trusting the stat tuple.
            size: if offset == size { size } else { 0 },
            mtime_ns: facts.mtime_ns.unwrap_or(0),
            ctime_ns: facts.ctime_ns.unwrap_or(0),
            inode: facts.inode.unwrap_or(0),
            looked_ns: facts.observed_at.map_or(0, |t| t.unix_ns()),
            window: Some(prefix.digest()),
            unrecorded_rewrite: None,
            material: None,
            part_index: 0,
            through: 0,
            history_waits: true,
            open_record: None,
            left: None,
        })
        .expect("cursor serializes"))
    }

    pub fn poll(&self, cursor: &Value, state: &mut AppendState) -> Result<Acquired, DriverError> {
        self.poll_in_parts(cursor, state, PART)
    }

    /// [`poll`](Self::poll) reading at most `part` bytes past the cursor.
    pub fn poll_in_parts(
        &self,
        cursor: &Value,
        state: &mut AppendState,
        part: u64,
    ) -> Result<Acquired, DriverError> {
        self.read(
            cursor,
            state,
            part,
            SameFile::Inode,
            &InputAccess::Local,
            self.framer,
        )
    }

    pub(crate) fn acquire(
        &self,
        cursor: &Value,
        state: &mut AppendState,
        access: &InputAccess,
    ) -> Result<Acquired, DriverError> {
        self.read(cursor, state, PART, SameFile::Inode, access, self.framer)
    }

    /// The next records of a segment in a capture's own spool. It only grows,
    /// so there is no rewrite to align against.
    ///
    /// Only a closed input can declare a trailing partial record a failure,
    /// as `eof` frames it. At intermediate part boundaries framing must still
    /// wait for more bytes.
    pub(crate) fn acquire_spooled(
        &self,
        cursor: &Value,
        read: &mut Option<SpoolRead>,
        access: &InputAccess,
        eof: Framer,
        index: Option<&mut super::live_stream::Index>,
    ) -> Result<Acquired, DriverError> {
        self.read(
            cursor,
            &mut AppendState::default(),
            PART,
            SameFile::Content(read, index),
            access,
            eof,
        )
    }

    /// One look at the file.
    fn read(
        &self,
        cursor: &Value,
        state: &mut AppendState,
        part: u64,
        mut same: SameFile<'_>,
        access: &InputAccess,
        eof: Framer,
    ) -> Result<Acquired, DriverError> {
        let previous: Cursor = if cursor.is_null() {
            Cursor::default()
        } else {
            serde_json::from_value(cursor.clone())
                .map_err(|e| DriverError::Cursor(e.to_string()))?
        };
        if previous.unrecorded_rewrite.is_some_and(|kind| {
            !matches!(
                kind,
                RevisionChange::Rewritten | RevisionChange::Replaced | RevisionChange::Truncated
            )
        }) {
            return Err(DriverError::Cursor(
                "invalid unrecorded rewrite kind".into(),
            ));
        }
        if !cursor.is_null() && previous.window.is_none() {
            return Err(DriverError::Cursor(
                "the append cursor has no prefix window".into(),
            ));
        }
        let (mut file, facts) = match access
            .open(&self.path)
            .and_then(|file| file_facts_of(&file).map(|facts| (file, facts)))
        {
            Ok(f) => f,
            Err(e) => {
                return Ok(Acquired {
                    memory: None,
                    input: self.input(),
                    observation: ObservationFacts {
                        unavailable: Some(format!("{}: {e}", self.path.display())),
                        changed: false,
                        observed_at: Some(sinex_model::Timestamp::now()),
                        ..Default::default()
                    },
                    revision: RevisionChange::Same,
                    material: None,
                    cursor_without_material: cursor.clone(),
                });
            }
        };
        let size = facts.size.unwrap_or(0);
        let mtime = facts.mtime_ns.unwrap_or(0);
        let ctime = facts.ctime_ns.unwrap_or(0);
        let inode = facts.inode.unwrap_or(0);
        let looked = facts.observed_at.map_or(0, |t| t.unix_ns());
        if previous.size == size
            && previous.mtime_ns == mtime
            && previous.ctime_ns == ctime
            && previous.inode == inode
            && previous.offset <= size
            && previous.looked_ns >= mtime.max(ctime) + RACY_NS
            && !cursor.is_null()
        {
            return Ok(Acquired {
                memory: None,
                input: self.input(),
                observation: ObservationFacts {
                    changed: false,
                    ..facts
                },
                revision: RevisionChange::Same,
                material: None,
                cursor_without_material: cursor.clone(),
            });
        }
        // A waiting history is checked by content even when the file was
        // replaced: a writer that rewrites the whole file (bash without
        // `histappend`) keeps the waiting bytes as its prefix and adds new
        // records after them, and those records are read like an append.
        let kept = if !cursor.is_null()
            && match same {
                SameFile::Inode => previous.inode == inode || previous.history_waits,
                SameFile::Content(..) => true,
                SameFile::Rewritten => false,
            }
            && previous.offset <= size
        {
            let carried = match &mut same {
                SameFile::Content(read, _) => read
                    .take()
                    .filter(|read| read.inode == inode && read.offset == previous.offset),
                _ => None,
            };
            let prefix = match carried {
                Some(read) => read.prefix,
                None => Prefix::read(&mut file, previous.offset)?,
            };
            let unchanged = Some(prefix.digest()) == previous.window;
            if let SameFile::Content(read, _) = &mut same
                && unchanged
            {
                **read = Some(SpoolRead {
                    inode,
                    offset: previous.offset,
                    prefix: prefix.clone(),
                });
            }
            unchanged.then_some(prefix)
        } else {
            None
        };
        let intact = kept.is_some();
        if !cursor.is_null() && !intact && previous.history_waits {
            // The file's earlier bytes have not been accepted, and a new
            // revision mixes them with whatever was added since: follow the
            // new revision from its end, leaving all of it waiting.
            drop(file);
            return Ok(Acquired {
                memory: None,
                input: self.input(),
                observation: facts,
                revision: RevisionChange::Same,
                material: None,
                cursor_without_material: self.follow(access)?,
            });
        }
        let (start, revision) = if cursor.is_null() {
            (0, RevisionChange::Appended)
        } else if intact {
            (
                previous.offset,
                previous
                    .unrecorded_rewrite
                    .unwrap_or(RevisionChange::Appended),
            )
        } else if previous.inode != inode {
            (0, RevisionChange::Replaced)
        } else if size < previous.offset {
            (0, RevisionChange::Truncated)
        } else {
            (0, RevisionChange::Rewritten)
        };
        file.seek(SeekFrom::Start(start))?;
        // Read in parts of at most PART bytes, ending on a record boundary,
        // so a file of any size is read in bounded state. A record longer
        // than a part grows the read until it completes; no record is
        // refused. A rewrite is read whole: aligning it against the previous
        // revision needs every record to tell which ones removed.
        let restart = start == 0 && !cursor.is_null();
        let available = size - start;
        let mut want = if restart {
            available
        } else {
            available.min(part.max(1))
        };
        let indexed = if let SameFile::Content(_, Some(index)) = &mut same {
            let ranges = index.ranges(start, size, part)?;
            want = ranges.last().map_or(0, |&(_, end)| end as u64);
            Some(ranges)
        } else {
            None
        };
        let mut data = Vec::new();
        let (mut records, mut consumed) = loop {
            data.clear();
            // Exactly the bytes asked for: growing by doubling would hold
            // up to twice a part.
            data.reserve_exact(usize::try_from(want).unwrap_or(usize::MAX));
            file.seek(SeekFrom::Start(start))?;
            (&mut file).take(want).read_to_end(&mut data)?;
            if let Some(records) = indexed {
                if data.len() as u64 != want {
                    return Err(DriverError::Read(
                        "indexed spool shortened while reading".into(),
                    ));
                }
                break (records, data.len());
            }
            if want >= available {
                break eof.frame(&data);
            }
            let mut framed = self.framer.frame(&data);
            // The window ends before the file does: where a record ends only
            // when the next begins, its last record may be one that the rest
            // of the file continues.
            if self.framer.last_record_grows()
                && let Some((last, _)) = framed.0.pop()
            {
                framed.1 = last;
            }
            if framed.1 > 0 {
                break framed;
            }
            want = want.saturating_mul(2).min(available);
        };
        if consumed > 0 {
            let after = access
                .open(&self.path)
                .and_then(|f| file_facts_of(&f))
                .map_err(|e| DriverError::file(&self.path, e))?;
            let same_file = after.inode == facts.inode;
            let changed = after.size != facts.size
                || after.mtime_ns != facts.mtime_ns
                || after.ctime_ns != facts.ctime_ns;
            let racy = looked < mtime.max(ctime) + RACY_NS;
            let stable = same_file
                && if matches!(same, SameFile::Content(..)) {
                    after.size >= Some(start + consumed as u64)
                } else if changed || racy {
                    let expected = if start > 0 {
                        kept.as_ref()
                            .expect("an appended prefix was checked")
                            .digest_after(&data[..consumed])
                    } else {
                        Prefix::empty().digest_after(&data[..consumed])
                    };
                    Prefix::read(&mut file, start + consumed as u64)?.digest() == expected
                } else {
                    true
                };
            if !stable {
                return Ok(Acquired {
                    memory: None,
                    input: self.input(),
                    observation: ObservationFacts {
                        unavailable: Some("the file changed while it was read".into()),
                        changed: false,
                        ..facts
                    },
                    revision: RevisionChange::Same,
                    material: None,
                    cursor_without_material: cursor.clone(),
                });
            }
        }
        let read_to_end = start + consumed as u64 == size || want >= available;
        // The record the cursor rests at, read again from its start.
        let mut kept = kept;
        let mut start = start;
        let mut replaced = None;
        if let (Some(open), true) = (&previous.open_record, intact) {
            match records.first() {
                Some(&(0, end))
                    if blake3::hash(&data[..end]).to_hex().as_str() == open.hash.as_str() =>
                {
                    if records.len() == 1 {
                        // Nothing but the record already read: the file may
                        // hold the start of a line that is not complete yet.
                        return Ok(Acquired {
                            memory: None,
                            input: self.input(),
                            observation: facts,
                            revision: RevisionChange::Same,
                            material: None,
                            cursor_without_material: serde_json::to_value(Cursor {
                                size,
                                mtime_ns: mtime,
                                ctime_ns: ctime,
                                inode,
                                looked_ns: looked,
                                ..previous
                            })
                            .expect("cursor serializes"),
                        });
                    }
                    // Unchanged and no longer last: its reading stands, and
                    // the new material begins after it.
                    kept.as_mut()
                        .expect("an appended prefix was checked")
                        .0
                        .update(&data[..end]);
                    data.drain(..end);
                    records.remove(0);
                    for record in &mut records {
                        *record = (record.0 - end, record.1 - end);
                    }
                    consumed -= end;
                    start += end as u64;
                }
                // Grown or edited: read as a new record below.
                Some(&(0, _)) => replaced = Some(open.location()),
                // The record is no longer there to read.
                _ => return self.read(cursor, state, part, SameFile::Rewritten, access, eof),
            }
        }
        let restarted = start == 0 && !cursor.is_null();
        let base = Cursor {
            offset: start,
            size,
            mtime_ns: mtime,
            ctime_ns: ctime,
            inode,
            looked_ns: looked,
            window: None,
            material: previous.material,
            part_index: previous.part_index,
            through: previous.through,
            history_waits: previous.history_waits,
            open_record: None,
            left: if restarted && revision == RevisionChange::Replaced && !intact {
                Some(previous.left.unwrap_or(Left {
                    offset: previous.offset,
                    looked_ns: previous.looked_ns,
                    found_ns: looked,
                }))
            } else {
                previous.left
            },
            unrecorded_rewrite: if restarted
                && matches!(
                    revision,
                    RevisionChange::Rewritten
                        | RevisionChange::Replaced
                        | RevisionChange::Truncated
                ) {
                Some(revision)
            } else {
                previous.unrecorded_rewrite
            },
        };
        if consumed == 0 {
            // A fresh poll has covered a known empty prefix, even when the file
            // contains only a partial record.
            let window = if !cursor.is_null() && start == previous.offset {
                previous.window.clone()
            } else {
                Some(Prefix::empty().digest())
            };
            let unchanged = Cursor { window, ..base };
            // A look that hashed the prefix because the last one came too
            // soon after a change, and found the same bytes, found nothing.
            let same_file = intact
                && previous.size == size
                && previous.mtime_ns == mtime
                && previous.inode == inode;
            return Ok(Acquired {
                memory: None,
                input: self.input(),
                observation: ObservationFacts {
                    changed: !same_file,
                    ..facts
                },
                revision: RevisionChange::Same,
                material: None,
                cursor_without_material: serde_json::to_value(unchanged)
                    .expect("cursor serializes"),
            });
        }
        data.truncate(consumed);
        let part_index = if base.material.is_some() {
            base.part_index
                .checked_add(1)
                .ok_or_else(|| DriverError::Cursor("the append part index cannot advance".into()))?
        } else {
            0
        };
        // A restart from the beginning (rewritten or truncated) is aligned
        // against what the previous revision contained; then the state becomes
        // the new revision's records.
        let restarted_records = start == 0 && !cursor.is_null();
        let id = MaterialId::new();
        // The last record of a file read to its end, when it can still grow:
        // where its reading is.
        let mut open = (self.framer.last_record_grows() && read_to_end)
            .then(|| records.last().copied())
            .flatten()
            .map(|(s, e)| {
                (
                    s,
                    OpenRecord {
                        material: id,
                        record_offset: s as u64,
                        hash: blake3::hash(&data[s..e]).to_hex().to_string(),
                    },
                )
            });
        let mut kept_runs = Vec::new();
        // A writer that replaces its file with the history it keeps (a shell
        // on exit) carries over the newest record read. A file without it is
        // another one, and the end of the first may be unread.
        let left = base.left.filter(|_| {
            state.order.back().is_none_or(|(newest, _, _)| {
                !records
                    .iter()
                    .any(|&(s, e)| blake3::hash(&data[s..e]).as_bytes() == newest)
            })
        });
        let (records, aligned, removed) = if restarted_records {
            let mut previous = std::mem::take(state);
            let aligning = !previous.is_empty();
            let mut fresh = Vec::new();
            for &(s, e) in &records {
                let read_at = match previous.take(&data[s..e]) {
                    // Read before: the record keeps that reading, and so
                    // does an open record.
                    Some(read_at) => {
                        if let Some((at, open)) = &mut open
                            && *at == s
                        {
                            open.material = read_at.material;
                            open.record_offset = read_at.record_offset;
                        }
                        Kept::note(&mut kept_runs, s, e, read_at);
                        read_at
                    }
                    None => {
                        fresh.push((s, e));
                        RecordLocation {
                            material: id,
                            record_offset: s as u64,
                        }
                    }
                };
                state.insert_at(*blake3::hash(&data[s..e]).as_bytes(), e - s, read_at);
            }
            // A record the writer expired keeps its reading; the record
            // the cursor rested at was read again grown, and its earlier
            // reading goes either way.
            let dropped = if self.framer.rewrites_expire() {
                replaced.into_iter().collect()
            } else {
                previous.remaining()
            };
            (fresh, aligning, dropped)
        } else {
            if let Some(replaced) = replaced {
                state.forget(replaced);
            }
            for &(s, e) in &records {
                state.insert(&data[s..e], id, s);
            }
            (records, false, replaced.into_iter().collect())
        };
        let previous_part = base.material;
        // One copy of the bytes, shared by the material and its cursors.
        let bytes = std::sync::Arc::new(data);
        // The check for any cursor inside this material: the prefix it
        // continues, followed by the material's bytes up to that point.
        let prefix = match kept {
            Some(prefix) if start > 0 => prefix,
            _ => Prefix::empty(),
        };
        if let SameFile::Content(read, _) = same {
            let mut prefix = prefix.clone();
            prefix.0.update(&bytes);
            *read = Some(SpoolRead {
                inode,
                offset: start + bytes.len() as u64,
                prefix,
            });
        }
        let tail_source = std::sync::Arc::clone(&bytes);
        let material_len = bytes.len();
        let history_waits = base.history_waits;
        let cursor_at = move |end: usize| -> Value {
            // Once everything read is admitted the cursor rests at the start
            // of a record that can still grow.
            let (rest, open_record) = match &open {
                Some((at, open)) if end == material_len => (*at, Some(open.clone())),
                _ => (end, None),
            };
            serde_json::to_value(Cursor {
                offset: start + rest as u64,
                // Only a cursor that covers everything this poll read may
                // skip an unchanged file. One left between two batches of the
                // same read has records after it, so it records no file size
                // and the next poll reads on from its offset.
                size: if end == material_len && read_to_end {
                    size
                } else {
                    0
                },
                mtime_ns: mtime,
                ctime_ns: ctime,
                inode,
                looked_ns: looked,
                window: Some(prefix.digest_after(&tail_source[..rest])),
                material: Some(id),
                part_index,
                through: end,
                unrecorded_rewrite: None,
                history_waits,
                open_record,
                left: None,
            })
            .expect("cursor serializes")
        };
        let mut manifest = sinex_model::Manifest::from_json(
            json!({"path": self.path.display().to_string(), "host": self.host, "file_offset": start, "media_type": "text/plain"}),
        );
        if let Some(file) = left {
            let record = records.first().map_or(0, |&(start, _)| start);
            manifest
                .details
                .insert(LEFT.into(), json!(LeftFile { file, record }));
        }
        if aligned {
            manifest.records = Some(records.clone());
            if !kept_runs.is_empty() {
                manifest.details.insert("kept".into(), json!(kept_runs));
            }
        }
        Ok(Acquired {
            memory: None,
            input: self.input(),
            observation: facts,
            revision,
            material: Some(NewMaterial {
                id,
                bytes: Vec::new(),
                stored: Some(super::StoredBytes::FramedMemory(bytes)),
                records,
                part_index,
                previous_part,
                reading_order: super::reading_order(&manifest),
                manifest,
                cursor_at: Box::new({
                    let cursor = cursor_at;
                    move |end| Ok(cursor(end))
                }),
                aligned,
                removed,

                owned_files: Vec::new(),
            }),
            cursor_without_material: Value::Null,
        })
    }
}

/// A run of a rewrite's bytes whose records were read before: the record
/// that starts `n` bytes into the run has its reading `n` bytes after
/// `record_offset` in `material`. Stored in the rewrite's manifest as
/// `[start, end, material, record_offset]`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Kept(usize, usize, MaterialId, u64);

impl Kept {
    /// Add the record at `start..end`, read before at `read_at`, to the runs.
    fn note(runs: &mut Vec<Kept>, start: usize, end: usize, read_at: RecordLocation) {
        if let Some(Kept(first, through, material, first_at)) = runs.last_mut()
            && *through == start
            && *material == read_at.material
            && start
                .checked_sub(*first)
                .and_then(|delta| first_at.checked_add(delta as u64))
                == Some(read_at.record_offset)
        {
            *through = end;
            return;
        }
        runs.push(Kept(start, end, read_at.material, read_at.record_offset));
    }
}

/// The framed records and the two ordered lists in the manifest are joined
/// once, in file order. Only the records retained in the restart tail need
/// their bytes read again for hashing.
struct Locations<'a> {
    id: MaterialId,
    fresh: Option<&'a [(usize, usize)]>,
    kept: Vec<Kept>,
    run: usize,
    kept_through: Option<usize>,
    active: Option<Kept>,
}

impl<'a> Locations<'a> {
    fn new(reference: &'a sinex_model::MaterialRef) -> Result<Self, DriverError> {
        let id = reference.id;
        let manifest = &reference.manifest;
        let kept = match manifest.details.get("kept") {
            None => Vec::new(),
            Some(runs) => Vec::<Kept>::deserialize(runs)
                .map_err(|e| append_error(id, format!("invalid kept runs ({:?})", e.classify())))?,
        };
        let fresh = manifest.records.as_deref();
        let mut remaining = fresh.unwrap_or_default();
        let mut through = 0;
        for &(start, end) in remaining {
            if start < through || end <= start || end as u64 > reference.length {
                return Err(append_error(id, "invalid or unordered fresh record ranges"));
            }
            through = end;
        }
        if fresh.is_none() && manifest.details.contains_key("kept") {
            return Err(append_error(
                id,
                "kept runs require an explicit fresh record list",
            ));
        }
        through = 0;
        let mut targets = Vec::with_capacity(kept.len());
        for &Kept(start, end, material, offset) in &kept {
            if start < through || end <= start || end as u64 > reference.length {
                return Err(append_error(id, "invalid or unordered kept runs"));
            }
            if material == id {
                return Err(append_error(id, "a kept run points to its own material"));
            }
            let target_end = offset
                .checked_add((end - start) as u64)
                .ok_or_else(|| append_error(id, "kept offset overflows"))?;
            targets.push((material, offset, target_end));
            through = end;

            while remaining.first().is_some_and(|&(_, end)| end <= start) {
                remaining = &remaining[1..];
            }
            if remaining.first().is_some_and(|&(start, _)| start < end) {
                return Err(append_error(id, "fresh records and kept runs overlap"));
            }
        }
        // A rewrite may reorder earlier records, but it consumes each
        // earlier reading at most once.
        targets.sort_unstable();
        if targets
            .windows(2)
            .any(|pair| pair[0].0 == pair[1].0 && pair[1].1 < pair[0].2)
        {
            return Err(append_error(
                id,
                "kept runs name overlapping reading locations",
            ));
        }
        Ok(Self {
            id,
            fresh,
            kept,
            run: 0,
            kept_through: None,
            active: None,
        })
    }

    fn record(
        &mut self,
        start: usize,
        end: usize,
        within_records: bool,
    ) -> Result<RecordLocation, DriverError> {
        let own = RecordLocation {
            material: self.id,
            record_offset: start as u64,
        };
        let Some(fresh) = &mut self.fresh else {
            return Ok(own);
        };
        let next_fresh = fresh.first().map(|&(start, _)| start);
        let run = self.kept.get(self.run);
        let next_kept = run.map(|Kept(first, ..)| self.kept_through.unwrap_or(*first));
        if within_records {
            // Every listed span must own at least one frame. Consume the span
            // on its first frame, retaining the byte mapping for later ones.
            if self.active.as_ref().is_none_or(|span| start >= span.1) {
                self.active = if next_fresh.is_some_and(|f| next_kept.is_none_or(|k| f < k)) {
                    fresh.split_first().map(|(&(s, e), rest)| {
                        *fresh = rest;
                        Kept(s, e, self.id, s as u64)
                    })
                } else {
                    run.cloned().inspect(|_| self.run += 1)
                };
            }
            if let Some(&Kept(first, through, material, offset)) = self.active.as_ref()
                && start >= first
                && end <= through
            {
                return Ok(RecordLocation {
                    material,
                    record_offset: offset + (start - first) as u64,
                });
            }
            return Err(append_error(self.id, "record outside listed spans"));
        }
        if next_fresh.is_some_and(|fresh| next_kept.is_none_or(|kept| fresh < kept)) {
            if let Some(((first, through), rest)) = fresh.split_first()
                && (*first, *through) == (start, end)
            {
                *fresh = rest;
                return Ok(own);
            }
        } else if next_kept == Some(start)
            && let Some(&Kept(first, through, material, offset)) = run
            && end <= through
        {
            if end == through {
                self.run += 1;
                self.kept_through = None;
            } else {
                self.kept_through = Some(end);
            }
            // The run's ordered range and whole target span were checked.
            return Ok(RecordLocation {
                material,
                record_offset: offset + (start - first) as u64,
            });
        }
        Err(append_error(
            self.id,
            format!("record {start}..{end} has no matching fresh range or kept run"),
        ))
    }

    fn finish(&self, admitted: usize) -> Result<(), DriverError> {
        let fresh = self.fresh.and_then(|ranges| ranges.first());
        let kept = self.kept.get(self.run);
        if fresh.is_some_and(|&(start, _)| start < admitted)
            || kept.is_some_and(|Kept(start, ..)| self.kept_through.unwrap_or(*start) < admitted)
        {
            return Err(append_error(
                self.id,
                "location evidence extends beyond the framed records",
            ));
        }
        Ok(())
    }
}

fn append_error(id: MaterialId, reason: impl std::fmt::Display) -> DriverError {
    DriverError::InvalidMaterial(format!("append material {id}: {reason}"))
}

/// What a cursor knows of the bytes before its offset, to tell that a later
/// look finds them unchanged.
#[derive(Clone)]
struct Prefix(blake3::Hasher);

impl Prefix {
    fn empty() -> Self {
        Self(blake3::Hasher::new())
    }

    /// Hash the complete prefix without holding it in memory.
    fn read(file: &mut std::fs::File, offset: u64) -> Result<Self, DriverError> {
        let io = |e: std::io::Error| DriverError::from(e);
        file.seek(SeekFrom::Start(0)).map_err(io)?;
        let mut prefix = Self::empty();
        let read = std::io::copy(&mut file.take(offset), &mut prefix.0).map_err(io)?;
        if read != offset {
            return Err(DriverError::Read(
                "the file shrank while its prefix was read".into(),
            ));
        }
        Ok(prefix)
    }

    fn digest(&self) -> String {
        self.digest_after(&[])
    }

    fn digest_after(&self, bytes: &[u8]) -> String {
        let mut hasher = self.0.clone();
        hasher.update(bytes);
        hasher.finalize().to_hex().to_string()
    }
}

/// Lines ending in `\n`.
pub fn lines(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
    let mut out = Vec::new();
    let mut start = 0;
    for (i, b) in bytes.iter().enumerate() {
        if *b == b'\n' {
            out.push((start, i + 1));
            start = i + 1;
        }
    }
    (out, start)
}

#[cfg(test)]
pub(crate) mod tests;
