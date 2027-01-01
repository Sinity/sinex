//! `LiveStream`: something that only exists while it is happening (an IPC
//! socket, D-Bus, netlink, a `journalctl --follow` child). Nothing upstream
//! keeps it, so capture writes each line, with the time it was received, to a
//! spool on disk before anything else happens. The spool is a directory of
//! segment files; capture closes a segment and starts the next one at 100 MiB
//! or after an hour.
//!
//! Acquisition reads the spool like any growing file: each poll stores the
//! complete records appended since the cursor as a new part, linked to the
//! previous one across segments. Each .stream holds the exact input bytes
//! after a fixed header with length, receive time and integrity digest.
//!
//! While a capture watches, its spool holds a mark that is renewed every few
//! seconds ([`Watch`]), so the end of watching is known after a clean stop
//! and bounded after a kill. A capture whose past is gone closes the time
//! before it with a gap as soon as it watches completely
//! ([`SpoolWriter::watching`]), whether or not anything happens afterwards.
//! A stream that cannot run (its program or socket is missing, its source
//! refuses the connection) is remembered per spool with the time it was
//! first found so and the reason ([`mark_unable`]), in memory for the
//! producer's health report and as a file in the spool directory so a
//! restart keeps it. A capture that catches up by reading closes that time
//! with its next record instead. Either way the spool gets a gap record, `{"received_ns": "<ns>", "gap": {"start", "end", "reason"}}`,
//! covering the interval. The drain reads a gap record as a `capture.gap` of
//! the spool's source before its parser sees any record ([`spooled_gap`]),
//! so every live stream records its outages the same way.
use super::append_file::{AppendFile, SpoolRead, lines};
use super::{Acquired, DriverError};
use crate::binding::Reader;
use crate::input::InputAccess;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sinex_model::event_types::capture::Gap;
use sinex_model::json::JsonExt;
use sinex_model::{InputRef, MaterialId, RevisionChange, Timestamp};
use std::fs::{File, OpenOptions};
use std::io::{BufRead, Write};
use std::ops::ControlFlow;
use std::os::unix::{ffi::OsStrExt, fs::FileExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

mod records;
pub use records::{Captured, HEADER_LEN, backup_prefix, segment_records};
pub(crate) use records::{material_bytes, received_at};

/// Why a stream could not run, as its gap names it ([sources](../../../../docs/sources.md#gaps)).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outage {
    /// The stream's source or connection dropped or is not there.
    Disconnected,
    /// The capture program did not start or exited with a failure.
    CaptureFailed,
    /// Capture was stopped, or ended without saying why.
    NotRunning,
    /// Capture ended without a stop: it was killed, or the machine went
    /// down. The time is the last one it is known to have watched.
    Interrupted,
}

impl Outage {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Disconnected => "disconnected",
            Self::CaptureFailed => "capture_failed",
            Self::NotRunning => "not_running",
            Self::Interrupted => "interrupted",
        }
    }
}

/// A stream that cannot run: since when, why, and the latest detail.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Unable {
    pub since: Timestamp,
    pub outage: Outage,
    pub reason: String,
}

fn unable_streams() -> &'static std::sync::Mutex<std::collections::BTreeMap<PathBuf, Unable>> {
    static UNABLE: std::sync::OnceLock<
        std::sync::Mutex<std::collections::BTreeMap<PathBuf, Unable>>,
    > = std::sync::OnceLock::new();
    UNABLE.get_or_init(Default::default)
}

pub const UNABLE_FILE: &str = "unable.json";

/// The mark's bytes, filled with spaces to one length, so that a watching
/// capture renews its mark with one write in place.
fn mark_bytes(unable: &Unable) -> Vec<u8> {
    let mut bytes = serde_json::to_vec(unable).expect("JSON serializes");
    bytes.resize(bytes.len().max(256), b' ');
    bytes
}

fn store_unable(spool: &Path, unable: &Unable) -> std::io::Result<()> {
    std::fs::create_dir_all(spool)?;
    let tmp = spool.join(format!(".{UNABLE_FILE}.tmp"));
    let mut file = File::create(&tmp)?;
    file.write_all(&mark_bytes(unable))?;
    file.sync_all()?;
    std::fs::rename(&tmp, spool.join(UNABLE_FILE))?;
    File::open(spool)?.sync_all()
}

/// The mark a previous capture process left in `spool`. A mark cut short by
/// a crash says nothing usable and counts as none.
pub(super) fn stored_unable(spool: &Path) -> std::io::Result<Option<Unable>> {
    match std::fs::read(spool.join(UNABLE_FILE)) {
        Ok(bytes) => Ok(serde_json::from_slice(&bytes).ok()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// How often a watching capture renews its mark: the most time a gap after
/// a kill can include that was in fact watched.
const RENEW_EVERY: Duration = Duration::from_secs(10);

/// A capture that watches now. Dropping it says that watching ended, for
/// whatever reason; [`mark_unable`] and [`mark_stopped`] then say why.
pub struct Watch {
    clock: crate::Clock,
    spool: PathBuf,
    done: Option<std::sync::mpsc::Sender<()>>,
    renewing: Option<std::thread::JoinHandle<()>>,
}

impl Watch {
    /// Replace whatever mark `spool` holds: its time is already a gap.
    pub(super) fn begin(clock: crate::Clock, spool: &Path, at: Timestamp) -> std::io::Result<Self> {
        Self::renewed_every(clock, RENEW_EVERY, spool, at)
    }

    fn renewed_every(
        clock: crate::Clock,
        every: Duration,
        spool: &Path,
        at: Timestamp,
    ) -> std::io::Result<Self> {
        let mut streams = unable_streams().lock().unwrap_or_else(|e| e.into_inner());
        let mut watched = Unable {
            since: at,
            outage: Outage::Interrupted,
            reason: "capture ended without a stop".into(),
        };
        store_unable(spool, &watched)?;
        streams.remove(spool);
        drop(streams);
        let mark = OpenOptions::new()
            .write(true)
            .open(spool.join(UNABLE_FILE))?;
        let (done, ended) = std::sync::mpsc::channel::<()>();
        let shown = spool.to_owned();
        let renewing = std::thread::Builder::new()
            .name("watch-mark".into())
            .spawn(move || {
                while ended.recv_timeout(every) == Err(std::sync::mpsc::RecvTimeoutError::Timeout) {
                    // In the content, not only in the file's time: a restored
                    // spool has the bytes of its backup and new times.
                    watched.since = clock().max(watched.since);
                    if let Err(error) = mark.write_all_at(&mark_bytes(&watched), 0) {
                        eprintln!("{}: cannot renew the watch mark: {error}", shown.display());
                    }
                }
            })?;
        Ok(Self {
            clock,
            spool: spool.to_owned(),
            done: Some(done),
            renewing: Some(renewing),
        })
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        drop(self.done.take());
        if let Some(renewing) = self.renewing.take()
            && renewing.join().is_err()
        {
            eprintln!("{}: renewing the watch mark panicked", self.spool.display());
        }
        let ended = Unable {
            since: (self.clock)(),
            outage: Outage::NotRunning,
            reason: "capture ended".into(),
        };
        // An outage marked meanwhile began earlier and says more.
        let result = stored_unable(&self.spool).and_then(|stored| match stored {
            Some(stored) if stored.outage == Outage::Interrupted => {
                store_unable(&self.spool, &ended)
            }
            _ => Ok(()),
        });
        if let Err(error) = result {
            eprintln!(
                "{}: cannot mark the end of watching: {error}",
                self.spool.display()
            );
        }
    }
}

/// Capture into `spool` was told to stop at `at`. A time that began earlier
/// stays: nothing watched since then either.
pub fn mark_stopped(spool: &Path, at: Timestamp) -> std::io::Result<()> {
    let streams = unable_streams().lock().unwrap_or_else(|e| e.into_inner());
    let since = match stored_unable(spool)? {
        Some(stored) if stored.outage != Outage::NotRunning => return Ok(()),
        Some(stored) => stored.since.min(at),
        None => at,
    };
    let stopped = store_unable(
        spool,
        &Unable {
            since,
            outage: Outage::NotRunning,
            reason: "capture was stopped".into(),
        },
    );
    drop(streams);
    stopped
}

/// Remember that the stream spooled at `spool` cannot run now. The first
/// time and its outage stay, across restarts too, except that a known cause
/// replaces the bare end of capture; the detail follows the latest attempt.
pub fn mark_unable(
    spool: &Path,
    at: Timestamp,
    outage: Outage,
    reason: &str,
) -> std::io::Result<()> {
    let mut streams = unable_streams().lock().unwrap_or_else(|e| e.into_inner());
    // Another writer may have closed the outage since our last report.
    let first = stored_unable(spool)?;
    let unable = Unable {
        since: first.as_ref().map_or(at, |first| first.since),
        outage: match &first {
            Some(first) if first.outage != Outage::NotRunning => first.outage,
            _ => outage,
        },
        reason: reason.to_owned(),
    };
    if first.as_ref() != Some(&unable) {
        store_unable(spool, &unable)?;
    }
    streams.insert(spool.to_owned(), unable);
    Ok(())
}

/// The stream spooled at `spool` runs, or is no longer captured: forget
/// that it could not, in memory and on disk, returning what was remembered.
pub fn clear_unable(spool: &Path) -> std::io::Result<Option<Unable>> {
    let mut streams = unable_streams().lock().unwrap_or_else(|e| e.into_inner());
    let held = stored_unable(spool)?;
    match std::fs::remove_file(spool.join(UNABLE_FILE)) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    streams.remove(spool);
    Ok(held)
}

fn held_unable(spool: &Path) -> Option<Unable> {
    unable_streams()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(spool)
        .cloned()
}

/// Every stream that cannot run now, by spool.
pub fn unable() -> Vec<(PathBuf, Unable)> {
    unable_streams()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .map(|(spool, unable)| (spool.clone(), unable.clone()))
        .collect()
}

/// When capture closes a segment and starts the next.
#[derive(Clone, Copy, Debug)]
pub struct Rotation {
    pub max_bytes: u64,
    pub max_age: Duration,
}

impl Default for Rotation {
    fn default() -> Self {
        Self {
            max_bytes: 100 << 20,
            max_age: Duration::from_secs(3600),
        }
    }
}

/// The capture side: appends received lines to the current segment.
pub struct SpoolWriter {
    clock: crate::Clock,
    health: Option<super::spool_health::Counter>,
    dir: PathBuf,
    rotation: Rotation,
    index: u64,
    file: File,
    written: u64,
    opened: Instant,
    unsynced: usize,
    syncs: u64,
    /// A write failed part way: the segment may end in a partial frame, so
    /// the next frame starts a new segment instead of joining it.
    torn: bool,
    /// When this capture began: where the gap of an outage before it ends,
    /// for a capture that catches up on it by reading.
    began: Timestamp,
    /// Whether an appended line proves that the stream runs. A capture whose
    /// past is gone says itself when it watches.
    lines_prove: bool,
    watch: Option<Watch>,
    _lock: File,
}

const SEGMENT_SUFFIX: &str = ".ndjson";

fn segment_path(dir: &Path, index: u64) -> PathBuf {
    dir.join(format!("{index:012}{SEGMENT_SUFFIX}"))
}

/// Segment indexes present in `dir`, ascending.
pub fn segments(dir: &Path) -> std::io::Result<Vec<u64>> {
    Ok(list(dir, &InputAccess::Local)?.into_keys().collect())
}

/// A directory walk can see a later rotation without seeing its predecessor.
/// Cut at the highest number observed, then collect that stable prefix afresh.
/// Nothing in the prefix is removed while the publisher reads or backs it up.
pub(super) fn list(
    dir: &Path,
    access: &InputAccess,
) -> std::io::Result<std::collections::BTreeMap<u64, bool>> {
    let first = list_through(dir, access, u64::MAX)?;
    let Some(&last) = first.keys().next_back() else {
        return Ok(first);
    };
    drop(first);
    let present = list_through(dir, access, last)?;
    if !present.contains_key(&last) {
        return Err(std::io::Error::other(format!(
            "spool segment {last} disappeared"
        )));
    }
    Ok(present)
}

fn list_through(
    dir: &Path,
    access: &InputAccess,
    last: u64,
) -> std::io::Result<std::collections::BTreeMap<u64, bool>> {
    let mut out = std::collections::BTreeMap::new();
    for entry in access.entries(dir)? {
        let name = entry?.file_name();
        let name = name.to_string_lossy();
        if let Some((stem, ext @ ("stream" | "ndjson"))) = name.rsplit_once('.')
            && let Ok(index) = stem.parse::<u64>()
            && index <= last
            && out.insert(index, ext == "stream").is_some()
        {
            return Err(std::io::Error::other("duplicate spool segment"));
        }
    }
    Ok(out)
}

/// Earlier retained failures can be sparse. From the saved position on,
/// every number must exist, including gap records and empty segments.
pub fn backup_segments(dir: &Path, from: Option<u64>) -> std::io::Result<Vec<PathBuf>> {
    let present = list(dir, &InputAccess::Local)?;
    if let Some(start) = from.or_else(|| present.keys().next().copied()) {
        let mut next = start;
        for (&index, _) in present.range(start..) {
            if index != next {
                return Err(std::io::Error::other(format!(
                    "spool segment {next} is missing"
                )));
            }
            next = index.saturating_add(1);
        }
        if !present.contains_key(&start) {
            return Err(std::io::Error::other(format!(
                "spool segment {start} is missing"
            )));
        }
    }
    Ok(present
        .into_iter()
        .map(|(index, native)| {
            if native {
                stream_path(dir, index)
            } else {
                segment_path(dir, index)
            }
        })
        .collect())
}

/// Creating a successor allows removal of the preceding file. A competing
/// capture must neither rotate it nor replace its owner's watch mark.
pub fn lock_spool(dir: &Path) -> std::io::Result<File> {
    let file = File::open(dir)?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(std::fs::TryLockError::WouldBlock) => Err(std::io::Error::new(
            std::io::ErrorKind::WouldBlock,
            "another writer or drain owns this spool",
        )),
        Err(std::fs::TryLockError::Error(error)) => Err(error),
    }
}

/// Close the last segment of a stopped capture so the ordinary reader
/// can account for a damaged suffix too. Reuse an empty native successor
/// when retrying a drain after a lost acknowledgment.
#[must_use = "hold the directory lock through drain verification"]
pub fn close_for_drain(dir: &Path) -> std::io::Result<File> {
    let lock = lock_spool(dir)?;
    let present = list(dir, &InputAccess::Local)?;
    let Some((&last, &native)) = present.last_key_value() else {
        return Ok(lock);
    };
    if !native || stream_path(dir, last).symlink_metadata()?.len() != 0 {
        let next = last
            .checked_add(1)
            .ok_or_else(|| std::io::Error::other("no next spool segment"))?;
        create_segment(dir, next)?.sync_all()?;
    }
    lock.sync_all()?;
    Ok(lock)
}

/// Confirm both the committed position and the removal of consumed segments.
pub fn verify_drained(dir: &Path, cursor: &Value) -> std::io::Result<()> {
    let present = if dir.try_exists()? {
        list(dir, &InputAccess::Local)?
    } else {
        Default::default()
    };
    let Some((&last, _)) = present.last_key_value() else {
        return if cursor.is_null() {
            Ok(())
        } else {
            Err(std::io::Error::other(
                "saved spool position without a segment",
            ))
        };
    };
    if present.len() != 1 || !present[&last] {
        return Err(std::io::Error::other(
            "unresolved spool segments after drain",
        ));
    }
    let metadata = stream_path(dir, last).symlink_metadata()?;
    if !metadata.is_file()
        || metadata.len() != 0
        || !serde_json::from_value::<Cursor>(cursor.clone()).is_ok_and(|state| {
            state.segment == last
                && state.at_empty_segment()
                && state.last_material.is_some() == (state.part_base > 0)
        })
    {
        return Err(std::io::Error::other(
            "spool has not drained to the empty native segment",
        ));
    }
    Ok(())
}

fn stream_path(dir: &Path, index: u64) -> PathBuf {
    dir.join(format!("{index:012}.stream"))
}

fn create_segment(dir: &Path, index: u64) -> std::io::Result<File> {
    let file = OpenOptions::new()
        .create_new(true)
        .append(true)
        .open(stream_path(dir, index))?;
    File::open(dir)?.sync_all()?;
    Ok(file)
}

pub(super) fn indexes(dir: &Path, suffix: &str, access: &InputAccess) -> std::io::Result<Vec<u64>> {
    let mut out = Vec::new();
    for entry in access.entries(dir)? {
        let name = entry?.file_name();
        let name = name.to_string_lossy();
        if let Some(stem) = name.strip_suffix(suffix)
            && let Ok(index) = stem.parse::<u64>()
        {
            out.push(index);
        }
    }
    out.sort_unstable();
    Ok(out)
}

/// The interval a gap record covers. The stream is the spool's source, so
/// the record does not name it.
#[derive(Serialize, Deserialize)]
struct SpooledGap {
    start: Option<Timestamp>,
    end: Option<Timestamp>,
    reason: String,
}

fn gap_frame(received: Timestamp, gap: &SpooledGap) -> Vec<u8> {
    let mut bytes = serde_json::to_vec(&json!({
        "received_ns": received.unix_ns().to_string(),
        "gap": gap,
    }))
    .expect("JSON object serializes");
    bytes.push(b'\n');
    bytes
}

/// Whether `manifest` describes a part of a live-stream spool.
pub fn is_spool(manifest: &sinex_model::Manifest) -> bool {
    manifest.details.contains_key("spool_segment")
}

/// The gap a spooled record holds, as a gap of `stream`, when it is a gap
/// record and not a captured line. A captured line's text is a JSON string,
/// so an unescaped `"gap":` occurs only as the gap record's key.
pub fn spooled_gap(raw: &[u8], stream: &str) -> Option<Result<Gap, String>> {
    const KEY: &[u8] = b"\"gap\":";
    if !raw.windows(KEY.len()).any(|w| w == KEY) {
        return None;
    }
    #[derive(Deserialize)]
    struct Record {
        gap: SpooledGap,
    }
    Some(
        serde_json::from_slice::<Record>(raw)
            .map_err(|e| format!("spooled gap record: {e}"))
            .and_then(|record| {
                let gap = Gap {
                    stream: stream.to_owned(),
                    start: record.gap.start,
                    end: record.gap.end,
                    reason: record.gap.reason,
                    sequence: None,
                };
                if gap.reason.trim().is_empty()
                    || matches!((gap.start, gap.end), (Some(s), Some(e)) if e < s)
                {
                    return Err("invalid spooled gap interval".into());
                }
                Ok(gap)
            }),
    )
}

impl SpoolWriter {
    pub fn now(&self) -> Timestamp {
        (self.clock)()
    }
    /// Open the spool, continuing after its last segment. A capture restart
    /// never appends to a segment an earlier capture may have left with a
    /// partial line.
    pub fn open(
        clock: crate::Clock,
        dir: impl Into<PathBuf>,
        rotation: Rotation,
    ) -> std::io::Result<Self> {
        let dir = dir.into();
        std::fs::create_dir_all(&dir)?;
        let lock = lock_spool(&dir)?;
        let index = segments(&dir)?.last().map_or(0, |last| last + 1);
        // Only the spool survives a handoff. Its previous owner may have
        // replaced or cleared the mark in our process's health report.
        {
            let mut streams = unable_streams().lock().unwrap_or_else(|e| e.into_inner());
            if let Some(stored) = stored_unable(&dir)? {
                streams.insert(dir.clone(), stored);
            } else {
                streams.remove(&dir);
            }
        }
        let file = create_segment(&dir, index)?;
        Ok(Self {
            _lock: lock,
            health: super::spool_health::counter(&dir),
            dir,
            rotation,
            index,
            file,
            written: 0,
            opened: Instant::now(),
            unsynced: 0,
            syncs: 0,
            torn: false,
            clock,
            began: clock(),
            lines_prove: true,
            watch: None,
        })
    }

    /// Open the spool of a capture whose past is gone: only
    /// [`Self::watching`] ends the time nothing was watched.
    pub fn open_unwatched(
        clock: crate::Clock,
        dir: impl Into<PathBuf>,
        rotation: Rotation,
    ) -> std::io::Result<Self> {
        Ok(Self {
            lines_prove: false,
            ..Self::open(clock, dir, rotation)?
        })
    }

    /// From now on nothing is missed. The time before, back to the last one
    /// known to be watched, becomes a gap at once: nothing may ever follow.
    pub fn watching(&mut self) -> std::io::Result<()> {
        if self.watch.is_some() {
            return Ok(());
        }
        let now = self.now();
        self.close_gap(now, now)?;
        // Replaces the closed mark in one rename, after its gap is synced.
        self.watch = Some(Watch::begin(self.clock, &self.dir, now)?);
        Ok(())
    }

    /// Append the gap of the time marked in this spool, if any, and sync it.
    fn close_gap(&mut self, received: Timestamp, end: Timestamp) -> std::io::Result<bool> {
        let Some(unable) = held_unable(&self.dir) else {
            return Ok(false);
        };
        // A gap is a control record, never part of a source's byte stream.
        self.sync()?;
        let gap = gap_frame(
            received,
            &SpooledGap {
                start: Some(unable.since),
                end: Some(end.max(unable.since)),
                reason: unable.outage.as_str().into(),
            },
        );
        let index = self.index + 1;
        let mut file = File::create_new(segment_path(&self.dir, index))?;
        self.index = index;
        self.torn = true;
        file.write_all(&gap)?;
        file.sync_all()?;
        if let Some(counter) = &self.health {
            counter
                .lock()
                .unwrap()
                .captured_line(index, gap.len() as u64);
        }
        self.rotate()?;
        Ok(true)
    }

    /// Sources that produce JSON lines supply the value before serialization.
    pub fn append_json(
        &mut self,
        received: Timestamp,
        record: &impl Serialize,
    ) -> std::io::Result<()> {
        let mut line = serde_json::to_vec(record)?;
        line.push(b'\n');
        self.append(received, &line)
    }

    /// Append one complete native record, including its terminator, if any.
    pub fn append(&mut self, received: Timestamp, line: &[u8]) -> std::io::Result<()> {
        if line.is_empty() {
            return Err(std::io::Error::other("a stream record needs bytes"));
        }
        if self.torn
            || self.written >= self.rotation.max_bytes
            || self.opened.elapsed() >= self.rotation.max_age
        {
            self.rotate()?;
        }
        // A stream that delivers a line runs, whatever was thought before.
        // The time it could not, until this capture began, is a gap, synced
        // before the mark goes so a crash cannot lose both.
        if self.lines_prove && self.close_gap(received, self.began)? {
            clear_unable(&self.dir)?;
        }
        let header = records::header(received, line)?;
        let length = (HEADER_LEN + line.len()) as u64;
        let mut health = self.health.as_ref().map(|counter| counter.lock().unwrap());
        self.torn = true;
        let mut slices = [std::io::IoSlice::new(&header), std::io::IoSlice::new(line)];
        let mut remaining = &mut slices[..];
        while !remaining.is_empty() {
            match self.file.write_vectored(remaining) {
                Ok(0) => return Err(std::io::ErrorKind::WriteZero.into()),
                Ok(n) => std::io::IoSlice::advance_slices(&mut remaining, n),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
        self.torn = false;
        if let Some(health) = &mut health {
            health.captured_line(self.index, length);
        }
        self.written += length;
        self.unsynced += 1;
        Ok(())
    }

    /// Sync everything appended so far to disk.
    pub fn sync(&mut self) -> std::io::Result<()> {
        if self.unsynced > 0 {
            self.file.sync_data()?;
            self.unsynced = 0;
            self.syncs += 1;
        }
        Ok(())
    }

    /// A handle that syncs everything appended so far, for a caller that
    /// must not block its thread on the sync; `None` when nothing is unsynced.
    /// The appends count as synced once the handle is taken: the caller
    /// reports a failed `sync_data` on it.
    pub fn sync_later(&mut self) -> std::io::Result<Option<File>> {
        if self.unsynced == 0 {
            return Ok(None);
        }
        let file = self.file.try_clone()?;
        self.unsynced = 0;
        self.syncs += 1;
        Ok(Some(file))
    }

    /// How many data syncs this writer has made.
    pub fn syncs(&self) -> u64 {
        self.syncs
    }

    fn rotate(&mut self) -> std::io::Result<()> {
        self.sync()?;
        self.file = create_segment(&self.dir, self.index + 1)?;
        self.index += 1;
        self.torn = false;
        self.written = 0;
        self.opened = Instant::now();
        Ok(())
    }

    pub fn segment(&self) -> u64 {
        self.index
    }
}

/// A live reader must let capture run its sync deadline before blocking.
/// The same framing code also accepts already collected source bytes.
pub trait CaptureInput: BufRead {
    fn ready(&self, timeout: Duration) -> std::io::Result<bool>;
}

impl CaptureInput for &[u8] {
    fn ready(&self, _: Duration) -> std::io::Result<bool> {
        Ok(true)
    }
}

impl<R: std::io::Read + std::os::fd::AsFd> CaptureInput for std::io::BufReader<R> {
    fn ready(&self, timeout: Duration) -> std::io::Result<bool> {
        use rustix::event::{PollFd, PollFlags, Timespec, poll};
        if !self.buffer().is_empty() {
            return Ok(true);
        }
        let mut fds = [PollFd::new(self.get_ref(), PollFlags::IN)];
        let timeout = Timespec::try_from(timeout).map_err(std::io::Error::other)?;
        Ok(poll(&mut fds, Some(&timeout))? != 0)
    }
}

/// Keep reading and syncing on the same thread. A sync failure must stop
/// capture while the source is quiet, before consuming its next record.
struct Receiving<'a> {
    input: &'a mut dyn CaptureInput,
    writer: &'a mut SpoolWriter,
    synced: &'a mut dyn FnMut(&[u8]) -> std::io::Result<()>,
    last: Vec<u8>,
    since: Instant,
    every: Duration,
}

impl Receiving<'_> {
    fn sync(&mut self) -> std::io::Result<()> {
        if self.last.is_empty() {
            return Ok(());
        }
        let result = self.writer.sync().and_then(|()| (self.synced)(&self.last));
        self.last.clear();
        result
    }
}

impl std::io::Read for Receiving<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let n = std::io::Read::read(&mut self.fill_buf()?, buf)?;
        self.consume(n);
        Ok(n)
    }
}

impl BufRead for Receiving<'_> {
    fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
        // Framing may stop in the middle of a journal field or line.
        // Check before every underlying read, not only between records.
        if !self.last.is_empty() {
            let left = self.every.saturating_sub(self.since.elapsed());
            if left.is_zero() || !self.input.ready(left)? || self.since.elapsed() >= self.every {
                self.sync()?;
            }
        }
        self.input.fill_buf()
    }

    fn consume(&mut self, amount: usize) {
        self.input.consume(amount)
    }
}

/// Copy lines including delimiters. EOF also completes an unterminated line.
pub fn capture_lines(
    reader: impl CaptureInput,
    spool: &mut SpoolWriter,
    sync_every: Duration,
) -> std::io::Result<u64> {
    capture_records(
        reader,
        spool,
        sync_every,
        |input, line| Ok(input.read_until(b'\n', line)? > 0),
        |_| Ok(()),
    )
}

/// Save progress (such as a journal cursor) only after the segment is durable.
/// A final sync also runs on EOF or a failed read.
pub fn capture_records(
    mut reader: impl CaptureInput,
    writer: &mut SpoolWriter,
    every: Duration,
    mut read: impl FnMut(&mut dyn BufRead, &mut Vec<u8>) -> std::io::Result<bool>,
    mut synced: impl FnMut(&[u8]) -> std::io::Result<()>,
) -> std::io::Result<u64> {
    let mut input = Receiving {
        input: &mut reader,
        writer,
        synced: &mut synced,
        last: Vec::new(),
        since: Instant::now(),
        every,
    };
    let mut record = Vec::new();
    let mut count = 0;
    loop {
        match read(&mut input, &mut record) {
            Ok(true) => {
                if input.last.is_empty() {
                    input.since = Instant::now();
                }
                if let Err(error) = input.writer.append(input.writer.now(), &record) {
                    // The preceding complete record still needs its sync.
                    input.sync()?;
                    return Err(error);
                }
                std::mem::swap(&mut input.last, &mut record);
                record.clear();
                count += 1;
                if every.is_zero() {
                    input.sync()?;
                }
            }
            result => {
                input.sync()?;
                return result.map(|_| count);
            }
        }
    }
}

fn closed_lines(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
    let (mut records, end) = lines(bytes);
    if end < bytes.len() {
        records.push((end, bytes.len()));
    }
    (records, bytes.len())
}

/// A live input whose origin is fixed across all bindings. The spool path
/// and host belong to each binding, including on resume.
#[derive(Clone, Copy)]
pub struct StreamInput {
    pub kind: &'static str,
    pub locator: &'static str,
}

impl StreamInput {
    pub fn open(self, spool: PathBuf, host: String) -> LiveStream {
        LiveStream::new(
            spool,
            InputRef {
                kind: self.kind.into(),
                locator: self.locator.into(),
                host,
            },
        )
    }

    pub fn reader(self, binding: &crate::Binding) -> crate::Reading {
        crate::binding::polled(self.open(binding.input.clone(), binding.settings.host.clone()))
    }
}

/// The acquisition side.
pub struct LiveStream {
    pub spool: PathBuf,
    /// What is being captured, such as `{kind: "socket", locator:
    /// "hyprland:socket2"}`.
    pub input: InputRef,
    staged: Option<InputAccess>,
    more: bool,
    read: Option<SpoolRead>,
    next_offer: Option<Instant>,
}

impl LiveStream {
    pub fn new(spool: PathBuf, input: InputRef) -> Self {
        Self {
            spool,
            input,
            staged: None,
            more: false,
            read: None,
            next_offer: None,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cursor {
    pub segment: u64,
    /// The `AppendFile` cursor within the segment.
    pub inner: Value,
    /// Parts stored from earlier segments, so part numbers keep counting.
    pub part_base: u32,
    /// The last part stored, so the first part of a new segment links to it.
    pub last_material: Option<MaterialId>,
}

impl Cursor {
    /// A closed segment has been fully consumed and the next empty segment
    /// actually observed. A missing inner cursor is not a seal.
    pub fn at_empty_segment(&self) -> bool {
        serde_json::from_value::<super::append_file::Cursor>(self.inner.clone()).is_ok_and(
            |inner| {
                inner.material.is_none()
                    && inner.offset == 0
                    && inner.size == 0
                    && inner.part_index == 0
                    && inner.through == 0
                    && inner.open_record.is_none()
                    && inner.left.is_none()
                    && inner.unrecorded_rewrite.is_none()
                    && !inner.history_waits
            },
        )
    }
}

// Pace only the open segment. Rotation and a restarted reader get a turn
// immediately. No checkpoint or deadline moves while the tail grows.
pub(super) fn small_tail(path: &Path, cursor: &Value) -> bool {
    let offset = super::spool_health::line_offset(cursor);
    path.metadata().is_ok_and(|meta| {
        meta.len()
            .checked_sub(offset)
            .is_some_and(|n| n < 256 * 1024)
    })
}

/// Short enough that a record is visible within the five seconds
/// docs/sources.md promises.
const OFFER_EVERY: Duration = Duration::from_secs(4);

pub(super) fn next_offer(now: Instant, acquired: &Acquired, more: bool) -> Option<Instant> {
    (acquired.material.is_some() && !more).then(|| now + OFFER_EVERY)
}

impl Reader for LiveStream {
    fn stage_from(&mut self, access: InputAccess) -> Result<(), String> {
        self.staged = Some(access);
        Ok(())
    }

    fn line_input(&self) -> Option<InputRef> {
        Some(self.input.clone())
    }

    fn poll_live(
        &mut self,
        clock: crate::Clock,
        cursor: &Value,
        now: Instant,
    ) -> Result<ControlFlow<Instant, Acquired>, DriverError> {
        if let Some(deadline) = self.next_offer
            && now < deadline
            && let Some(segment) = cursor.u64("segment")
            && let Some(next) = segment.checked_add(1)
            && !segment_path(&self.spool, next).exists()
            && !stream_path(&self.spool, next).exists()
            && small_tail(&stream_path(&self.spool, segment), cursor)
        {
            return Ok(ControlFlow::Break(deadline));
        }
        let acquired = self.poll(clock, cursor)?;
        self.next_offer = next_offer(now, &acquired, self.more);
        Ok(ControlFlow::Continue(acquired))
    }

    fn poll(&mut self, clock: crate::Clock, cursor: &Value) -> Result<Acquired, DriverError> {
        self.more = false;
        let mut state: Cursor = super::decode_cursor(cursor)?;
        let access = self.staged.as_ref().unwrap_or(&InputAccess::Local);
        let present = match list(&self.spool, access) {
            Ok(present) => present,
            // Capture has not created its spool yet.
            Err(e) if self.staged.is_none() && e.kind() == std::io::ErrorKind::NotFound => {
                Default::default()
            }
            Err(e) => {
                return Err(DriverError::Read(format!(
                    "spool {}: {e}",
                    self.spool.display()
                )));
            }
        };
        let Some(first) = present.keys().next() else {
            // Capture has not written anything yet: an unchanged look.
            return Ok(Acquired::without_material(
                self.input.clone(),
                sinex_model::ObservationFacts {
                    observed_at: Some(clock()),
                    changed: false,
                    ..Default::default()
                },
                cursor.clone(),
            ));
        };
        if cursor.is_null() {
            state.segment = *first;
        }
        loop {
            let segment = state.segment;
            let native = present
                .get(&segment)
                .copied()
                .ok_or_else(|| DriverError::Read(format!("spool segment {segment} is missing")))?;
            let later = present
                .keys()
                .next_back()
                .is_some_and(|last| *last > segment);
            let closed = later || self.staged.is_some();
            let file = AppendFile {
                path: if native {
                    stream_path(&self.spool, segment)
                } else {
                    segment_path(&self.spool, segment)
                },
                host: self.input.host.clone(),
                framer: crate::Framer::incremental(if native { records::frames } else { lines }),
            };
            // Closing turns an incomplete suffix into a final failed record.
            // A native read can also stop at the manifest's record budget.
            if (native || closed) && state.inner.u64("offset") < state.inner.u64("size") {
                state.inner["size"] = json!(0);
            }
            let closed_eof = closed.then(|| {
                crate::Framer::incremental(if native {
                    records::closed_frames
                } else {
                    closed_lines
                })
            });
            let mut acquired =
                file.acquire_spooled(clock, &state.inner, &mut self.read, access, closed_eof)?;
            acquired.input = self.input.clone();
            if let Some(material) = &mut acquired.material {
                let physical = material.records.last().map_or(0, |r| r.1 as u64);
                if native {
                    records::unpack(material)?;
                }
                if native || closed {
                    // Replay must also visit the unterminated final record.
                    material.manifest.records = Some(material.records.clone());
                }
                let inner_part = material.part_index;
                material.part_index = state.part_base + inner_part;
                if inner_part == 0 {
                    material.previous_part = state.last_material;
                }
                material
                    .manifest
                    .details
                    .insert("spool_segment".into(), json!(state.segment));
                // Offsets restart in each segment; the segment number keeps
                // later records newer. Recorded so a replay computes the same.
                let offset = material.manifest.file_offset.unwrap_or(0);
                let base = (state.segment << 40) | offset;
                material.manifest.order_base = Some(base as i64);
                material.reading_order = super::reading_order(&material.manifest);
                let inner_cursor = material.cursor_at.clone();
                let wrapped = state.clone();
                let id = material.id;
                material.cursor_at = std::sync::Arc::new(move |end| {
                    let inner = inner_cursor(end)?;
                    Ok(serde_json::to_value(Cursor {
                        inner,
                        last_material: Some(id),
                        ..wrapped.clone()
                    })
                    .expect("cursor serializes"))
                });
                // A live stream only grows; a segment rewritten under capture
                // would be a bug in capture, not a source revision.
                acquired.revision = RevisionChange::Appended;
                acquired.cursor_without_material = Value::Null;
                self.more = later
                    || closed
                        && acquired
                            .observation
                            .size
                            .is_some_and(|size| offset + physical < size);
                super::note_previous_through(&cursor["inner"], &mut acquired);
                return Ok(acquired);
            }
            // An inaccessible segment is not an exhausted one. Keep
            // its position even when another segment follows it.
            if acquired.observation.unavailable.is_some() {
                acquired.cursor_without_material = cursor.clone();
                return Ok(acquired);
            }
            // Nothing new here. If capture has moved on to a later segment,
            // this one is closed: continue with the next.
            let Some(next) = present.keys().copied().find(|s| *s > state.segment) else {
                let inner = acquired.cursor_without_material.clone();
                acquired.input = self.input.clone();
                acquired.cursor_without_material =
                    serde_json::to_value(Cursor { inner, ..state }).expect("cursor serializes");
                return Ok(acquired);
            };
            if self.staged.is_none() && next != state.segment + 1 {
                return Err(DriverError::Read(format!(
                    "spool segment {} is missing",
                    state.segment + 1
                )));
            }
            let parts_here = state.inner.u64("part_index").map_or(0, |p| p as u32 + 1);
            let had_material = state.inner.get("material").is_some_and(|m| !m.is_null());
            state = Cursor {
                segment: next,
                inner: Value::Null,
                part_base: state.part_base + if had_material { parts_here } else { 0 },
                last_material: state.last_material,
            };
        }
    }

    fn has_more(&self) -> bool {
        self.more
    }

    /// Remove closed segments that every committed cursor has passed. Called
    /// after the batch carrying `committed` is stored; the bytes are in the
    /// content store by then, so the spool copy is no longer needed.
    fn committed(&mut self, committed: &Value) -> Result<usize, DriverError> {
        // Staged files are source evidence, not owned capture buffers.
        if self.staged.is_some() {
            return Ok(0);
        }
        (|| -> std::io::Result<usize> {
            let Ok(state) = serde_json::from_value::<Cursor>(committed.clone()) else {
                return Ok(0);
            };
            let mut removed = 0;
            for (index, native) in list(&self.spool, &InputAccess::Local)? {
                let path = if native {
                    stream_path(&self.spool, index)
                } else {
                    segment_path(&self.spool, index)
                };
                let keep = committed.array("keep_files").is_some_and(|paths| {
                    paths.iter().any(|p| {
                        serde_json::from_value::<Vec<u8>>(p.clone())
                            .is_ok_and(|keep| path.as_os_str().as_bytes() == keep.as_slice())
                    })
                });
                if index < state.segment && !keep {
                    std::fs::remove_file(&path)?;
                    removed += 1;
                }
            }
            Ok(removed)
        })()
        .map_err(DriverError::from)
    }
}

#[cfg(test)]
mod tests;
