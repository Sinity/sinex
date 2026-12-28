//! `LiveStream`: something that only exists while it is happening (an IPC
//! socket, D-Bus, netlink, a `journalctl --follow` child). Nothing upstream
//! keeps it, so capture writes each line, with the time it was received, to a
//! spool on disk before anything else happens. The spool is a directory of
//! segment files; capture closes a segment and starts the next one at 100 MiB
//! or after an hour.
//!
//! Acquisition reads the spool like any growing file: each poll stores the
//! complete records appended since the cursor as a new part, linked to the
//! previous one across segments. A record is one JSON line,
//! `{"received_ns": "<ns>", "line": "<text>"}`, or `"line_hex"` when the
//! captured bytes are not UTF-8, so the stored material keeps exactly what
//! arrived.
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
use super::append_file::{AppendFile, AppendState, lines};
use super::{Acquired, DriverError};
use crate::binding::Reader;
use crate::input::InputAccess;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sinex_model::event_types::capture::Gap;
use sinex_model::json::JsonExt;
use sinex_model::{InputRef, MaterialId, RevisionChange, Timestamp};
use std::fs::{File, OpenOptions};
use std::io::{BufRead, Write};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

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

const UNABLE_FILE: &str = "unable.json";

fn store_unable(spool: &Path, unable: &Unable) -> std::io::Result<()> {
    std::fs::create_dir_all(spool)?;
    let tmp = spool.join(format!(".{UNABLE_FILE}.tmp"));
    let mut file = File::create(&tmp)?;
    file.write_all(&serde_json::to_vec(unable).expect("JSON serializes"))?;
    if unable.outage == Outage::Interrupted
        && let Ok(since) = u64::try_from(unable.since.unix_ns())
    {
        // The file's time is the last one watched, also when only the reason
        // changes.
        file.set_modified(std::time::UNIX_EPOCH + Duration::from_nanos(since))?;
    }
    file.sync_all()?;
    std::fs::rename(&tmp, spool.join(UNABLE_FILE))?;
    File::open(spool)?.sync_all()
}

/// The mark a previous capture process left in `spool`. A mark cut short by
/// a crash says nothing usable and counts as none.
pub(super) fn stored_unable(spool: &Path) -> std::io::Result<Option<Unable>> {
    use std::io::Read;
    let mut file = match File::open(spool.join(UNABLE_FILE)) {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    let Ok(mut unable) = serde_json::from_slice::<Unable>(&bytes) else {
        return Ok(None);
    };
    if unable.outage == Outage::Interrupted {
        // A watching capture renews only the file's time.
        let renewed = file
            .metadata()?
            .modified()?
            .duration_since(std::time::UNIX_EPOCH)
            .ok()
            .and_then(|at| i128::try_from(at.as_nanos()).ok())
            .and_then(|ns| Timestamp::from_unix_ns(ns).ok());
        unable.since = renewed.map_or(unable.since, |at| at.max(unable.since));
    }
    Ok(Some(unable))
}

/// How often a watching capture renews its mark: the most time a gap after
/// a kill can include that was in fact watched.
const RENEW_EVERY: Duration = Duration::from_secs(10);

/// A capture that watches now. Dropping it says that watching ended, for
/// whatever reason; [`mark_unable`] and [`mark_stopped`] then say why.
pub struct Watch {
    spool: PathBuf,
    done: Option<std::sync::mpsc::Sender<()>>,
    renewing: Option<std::thread::JoinHandle<()>>,
}

impl Watch {
    /// Replace whatever mark `spool` holds: its time is already a gap.
    pub(super) fn begin(spool: &Path, at: Timestamp) -> std::io::Result<Self> {
        let mut streams = unable_streams().lock().unwrap_or_else(|e| e.into_inner());
        store_unable(
            spool,
            &Unable {
                since: at,
                outage: Outage::Interrupted,
                reason: "capture ended without a stop".into(),
            },
        )?;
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
                while ended.recv_timeout(RENEW_EVERY)
                    == Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                {
                    if let Err(error) = mark.set_modified(std::time::SystemTime::now()) {
                        eprintln!("{}: cannot renew the watch mark: {error}", shown.display());
                    }
                }
            })?;
        Ok(Self {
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
            since: Timestamp::now(),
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
    let first = match streams.get(spool) {
        Some(unable) => Some(unable.clone()),
        None => stored_unable(spool)?,
    };
    let unable = Unable {
        since: first.as_ref().map_or(at, |first| first.since),
        outage: match &first {
            Some(first) if first.outage != Outage::NotRunning => first.outage,
            _ => outage,
        },
        reason: reason.to_owned(),
    };
    if streams.get(spool) != Some(&unable) {
        store_unable(spool, &unable)?;
        streams.insert(spool.to_owned(), unable);
    }
    Ok(())
}

/// The stream spooled at `spool` runs, or is no longer captured: forget
/// that it could not, in memory and on disk, returning what was remembered.
pub fn clear_unable(spool: &Path) -> std::io::Result<Option<Unable>> {
    let mut streams = unable_streams().lock().unwrap_or_else(|e| e.into_inner());
    let held = match streams.get(spool) {
        Some(unable) => Some(unable.clone()),
        None => stored_unable(spool)?,
    };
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
}

const SEGMENT_SUFFIX: &str = ".ndjson";

fn segment_path(dir: &Path, index: u64) -> PathBuf {
    dir.join(format!("{index:012}{SEGMENT_SUFFIX}"))
}

/// Segment indexes present in `dir`, ascending.
pub fn segments(dir: &Path) -> std::io::Result<Vec<u64>> {
    indexes(dir, SEGMENT_SUFFIX, &InputAccess::Local)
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

/// One captured record as stored in the spool.
pub fn frame(received: Timestamp, line: &[u8]) -> Vec<u8> {
    let mut object = Map::new();
    object.insert(
        "received_ns".into(),
        Value::String(received.unix_ns().to_string()),
    );
    match std::str::from_utf8(line) {
        Ok(text) => object.insert("line".into(), Value::String(text.to_owned())),
        Err(_) => object.insert(
            "line_hex".into(),
            Value::String(line.iter().map(|b| format!("{b:02x}")).collect()),
        ),
    };
    let mut bytes = serde_json::to_vec(&Value::Object(object)).expect("JSON object serializes");
    bytes.push(b'\n');
    bytes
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
    /// Open the spool, continuing after its last segment. A capture restart
    /// never appends to a segment an earlier capture may have left with a
    /// partial line.
    pub fn open(dir: impl Into<PathBuf>, rotation: Rotation) -> std::io::Result<Self> {
        let dir = dir.into();
        std::fs::create_dir_all(&dir)?;
        let index = segments(&dir)?.last().map_or(0, |last| last + 1);
        // A mark an earlier capture process left still covers the time since.
        if let Some(stored) = stored_unable(&dir)? {
            unable_streams()
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entry(dir.clone())
                .or_insert(stored);
        }
        let file = OpenOptions::new()
            .create_new(true)
            .append(true)
            .open(segment_path(&dir, index))?;
        Ok(Self {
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
            began: Timestamp::now(),
            lines_prove: true,
            watch: None,
        })
    }

    /// Open the spool of a capture whose past is gone: only
    /// [`Self::watching`] ends the time nothing was watched.
    pub fn open_unwatched(dir: impl Into<PathBuf>, rotation: Rotation) -> std::io::Result<Self> {
        Ok(Self {
            lines_prove: false,
            ..Self::open(dir, rotation)?
        })
    }

    /// From now on nothing is missed. The time before, back to the last one
    /// known to be watched, becomes a gap at once: nothing may ever follow.
    pub fn watching(&mut self) -> std::io::Result<()> {
        if self.watch.is_some() {
            return Ok(());
        }
        let now = Timestamp::now();
        self.close_gap(now, now)?;
        // Replaces the closed mark in one rename, after its gap is synced.
        self.watch = Some(Watch::begin(&self.dir, now)?);
        Ok(())
    }

    /// Append the gap of the time marked in this spool, if any, and sync it.
    fn close_gap(&mut self, received: Timestamp, end: Timestamp) -> std::io::Result<bool> {
        let Some(unable) = held_unable(&self.dir) else {
            return Ok(false);
        };
        self.write(&gap_frame(
            received,
            &SpooledGap {
                start: Some(unable.since),
                end: Some(end.max(unable.since)),
                reason: unable.outage.as_str().into(),
            },
        ))?;
        self.sync()?;
        Ok(true)
    }

    /// Append one received line (without its terminator).
    pub fn append(&mut self, received: Timestamp, line: &[u8]) -> std::io::Result<()> {
        if self.written >= self.rotation.max_bytes || self.opened.elapsed() >= self.rotation.max_age
        {
            self.rotate()?;
        }
        // A stream that delivers a line runs, whatever was thought before.
        // The time it could not, until this capture began, is a gap, synced
        // before the mark goes so a crash cannot lose both.
        if self.lines_prove && self.close_gap(received, self.began)? {
            clear_unable(&self.dir)?;
        }
        self.write(&frame(received, line))
    }

    fn write(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        if self.torn {
            self.rotate()?;
        }
        let mut health = self.health.as_ref().map(|counter| counter.lock().unwrap());
        if let Err(error) = self.file.write_all(bytes) {
            self.torn = true;
            return Err(error);
        }
        if let Some(health) = &mut health {
            health.captured_line(self.index, bytes.len() as u64);
        }
        self.written += bytes.len() as u64;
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
    pub fn sync_later(&mut self) -> std::io::Result<Option<std::fs::File>> {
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
        self.index += 1;
        self.file = OpenOptions::new()
            .create_new(true)
            .append(true)
            .open(segment_path(&self.dir, self.index))?;
        self.torn = false;
        self.written = 0;
        self.opened = Instant::now();
        Ok(())
    }

    pub fn segment(&self) -> u64 {
        self.index
    }
}

/// Copy `reader`'s lines into the spool until it ends, syncing at least every
/// `sync_every`. Returns the number of lines captured. A final line without a
/// terminator is captured too: the stream ended, so it is complete.
pub fn capture_lines(
    mut reader: impl BufRead,
    spool: &mut SpoolWriter,
    sync_every: Duration,
) -> std::io::Result<u64> {
    let mut line = Vec::new();
    let mut count = 0;
    let mut last_sync = Instant::now();
    loop {
        line.clear();
        if reader.read_until(b'\n', &mut line)? == 0 {
            break;
        }
        let received = Timestamp::now();
        let body = line.strip_suffix(b"\n").unwrap_or(&line);
        spool.append(received, body)?;
        count += 1;
        if last_sync.elapsed() >= sync_every {
            spool.sync()?;
            last_sync = Instant::now();
        }
    }
    spool.sync()?;
    Ok(count)
}

/// Decode a spooled record: when it arrived and the bytes that arrived.
pub fn received(record: &Map<String, Value>) -> Result<(Timestamp, Vec<u8>), String> {
    let ns: i128 = record
        .str("received_ns")
        .and_then(|s| s.parse().ok())
        .ok_or("spooled record has no received_ns")?;
    let at = Timestamp::from_unix_ns(ns).map_err(|e| format!("received_ns out of range: {e}"))?;
    let bytes = match (record.get("line"), record.get("line_hex")) {
        (Some(Value::String(text)), _) => text.as_bytes().to_vec(),
        (_, Some(Value::String(hex))) => (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(hex.get(i..i + 2).unwrap_or("zz"), 16))
            .collect::<Result<_, _>>()
            .map_err(|e| format!("line_hex is not hex: {e}"))?,
        _ => return Err("spooled record has no line".into()),
    };
    Ok((at, bytes))
}

/// The acquisition side.
pub struct LiveStream {
    pub spool: PathBuf,
    /// What is being captured, such as `{kind: "socket", locator:
    /// "hyprland:socket2"}`.
    pub input: InputRef,
    staged: Option<InputAccess>,
    more: bool,
}

impl LiveStream {
    pub fn new(spool: PathBuf, input: InputRef) -> Self {
        Self {
            spool,
            input,
            staged: None,
            more: false,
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

impl Reader for LiveStream {
    fn stage_from(&mut self, access: InputAccess) -> Result<(), String> {
        self.staged = Some(access);
        Ok(())
    }

    fn spool(&self) -> Option<super::spool_health::Spool> {
        Some(super::spool_health::Spool::Lines)
    }

    fn poll(&mut self, cursor: &Value) -> Result<Acquired, DriverError> {
        self.more = false;
        let mut state: Cursor = if cursor.is_null() {
            Cursor::default()
        } else {
            serde_json::from_value(cursor.clone())
                .map_err(|e| DriverError::Cursor(e.to_string()))?
        };
        let access = self.staged.as_ref().unwrap_or(&InputAccess::Local);
        let present = match indexes(&self.spool, SEGMENT_SUFFIX, access) {
            Ok(present) => present,
            // Capture has not created its spool yet.
            Err(e) if self.staged.is_none() && e.kind() == std::io::ErrorKind::NotFound => {
                Vec::new()
            }
            Err(e) => {
                return Err(DriverError::Read(format!(
                    "spool {}: {e}",
                    self.spool.display()
                )));
            }
        };
        let Some(first) = present.first() else {
            // Capture has not written anything yet: an unchanged look.
            return Ok(Acquired {
                memory: None,
                input: self.input.clone(),
                observation: sinex_model::ObservationFacts {
                    observed_at: Some(Timestamp::now()),
                    changed: false,
                    ..Default::default()
                },
                revision: RevisionChange::Same,
                material: None,
                cursor_without_material: cursor.clone(),
            });
        };
        if cursor.is_null() {
            state.segment = *first;
        }
        loop {
            let file = AppendFile {
                path: segment_path(&self.spool, state.segment),
                host: self.input.host.clone(),
                framer: crate::Framer::incremental(lines),
            };
            // A spool only grows, so there is no rewrite to align against.
            let mut acquired = file.acquire(&state.inner, &mut AppendState::default(), access)?;
            acquired.input = self.input.clone();
            if let Some(material) = &mut acquired.material {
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
                let inner_cursor =
                    std::mem::replace(&mut material.cursor_at, Box::new(|_| Ok(Value::Null)));
                let wrapped = state.clone();
                let id = material.id;
                material.cursor_at = Box::new(move |end| {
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
                self.more = present.last().is_some_and(|last| *last > state.segment);
                return Ok(acquired);
            }
            // An inaccessible staged segment is not an exhausted one. Keep
            // its position even when another segment follows it.
            if self.staged.is_some() && acquired.observation.unavailable.is_some() {
                acquired.cursor_without_material = cursor.clone();
                return Ok(acquired);
            }
            // Nothing new here. If capture has moved on to a later segment,
            // this one is closed: continue with the next.
            let Some(next) = present.iter().copied().find(|s| *s > state.segment) else {
                let inner = acquired.cursor_without_material.clone();
                acquired.input = self.input.clone();
                acquired.cursor_without_material =
                    serde_json::to_value(Cursor { inner, ..state }).expect("cursor serializes");
                return Ok(acquired);
            };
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
            for index in segments(&self.spool)? {
                let path = segment_path(&self.spool, index);
                let keep = committed.array("keep_files").is_some_and(|paths| {
                    paths.iter().any(|p| {
                        serde_json::from_value::<Vec<u8>>(p.clone())
                            .is_ok_and(|keep| path.as_os_str().as_bytes() == keep.as_slice())
                    })
                });
                if index < state.segment && !keep {
                    std::fs::remove_file(segment_path(&self.spool, index))?;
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
