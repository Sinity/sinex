//! Append-only pcapng capture. Segment numbers order files, capture UUIDs
//! delimit parser history. A successor seals an interrupted predecessor even
//! if the writer never reached its explicit close marker.
use super::append_file::{AppendFile, SpoolRead};
use super::live_stream::{self, Rotation};
use super::{Acquired, DriverError, pcapng, spool_health};
use crate::binding::Reader;
use crate::input::InputAccess;
use rustix::fs::{CWD, Mode, OFlags, ResolveFlags, openat2};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sinex_model::event_types::capture::Gap;
use sinex_model::json::JsonExt;
use sinex_model::{InputRef, MaterialId, RevisionChange, Timestamp};
use std::fs::File;
use std::io::{self, Read, Write};
use std::ops::ControlFlow;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::Instant;

pub fn segments(dir: &Path) -> io::Result<Vec<u64>> {
    live_stream::indexes(dir, ".pcapng", &InputAccess::Local)
}

fn next(index: u64) -> io::Result<u64> {
    index
        .checked_add(1)
        .ok_or_else(|| io::Error::other("segment number exhausted"))
}

fn name(index: u64) -> String {
    format!("{index:012}.pcapng")
}

fn marker(index: u64) -> String {
    format!("{index:012}.closed")
}

struct Directory {
    file: File,
    mode: u32,
}

// Resolve existing parents without following aliases, then create each
// missing component relative to its parent and sync the directory entry.
fn open_directory(path: &Path, mode: u32) -> io::Result<File> {
    let open = || {
        openat2(
            CWD,
            path,
            OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::RDONLY,
            Mode::empty(),
            ResolveFlags::NO_SYMLINKS,
        )
    };
    match open() {
        Ok(file) => Ok(file.into()),
        Err(rustix::io::Errno::NOENT) => {
            let parent = path
                .parent()
                .ok_or_else(|| io::Error::other("missing spool parent"))?;
            let name = path
                .file_name()
                .ok_or_else(|| io::Error::other("missing spool name"))?;
            let parent = open_directory(parent, mode)?;
            match rustix::fs::mkdirat(&parent, name, Mode::from_raw_mode(mode)) {
                Ok(()) => parent.sync_all()?,
                Err(rustix::io::Errno::EXIST) => {}
                Err(error) => return Err(error.into()),
            }
            Ok(open()?.into())
        }
        Err(error) => Err(error.into()),
    }
}

impl Directory {
    fn open(path: &Path, daemon_read: bool) -> io::Result<Self> {
        let mode = if daemon_read { 0o2750 } else { 0o700 };
        if path.file_name().is_none() {
            return Err(io::Error::other("capture needs its own spool directory"));
        }
        let file = open_directory(&std::path::absolute(path)?, mode)?;
        match file.try_lock() {
            Ok(()) => {}
            Err(std::fs::TryLockError::WouldBlock) => {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "another writer owns this spool",
                ));
            }
            Err(std::fs::TryLockError::Error(error)) => return Err(error),
        }
        file.set_permissions(std::fs::Permissions::from_mode(mode))?;
        Ok(Self {
            file,
            mode: if daemon_read { 0o640 } else { 0o600 },
        })
    }

    fn create(&self, name: &str) -> io::Result<File> {
        let file = File::from(openat2(
            &self.file,
            name,
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::from_raw_mode(self.mode),
            ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS,
        )?);
        file.set_permissions(std::fs::Permissions::from_mode(self.mode))?;
        self.file.sync_all()?;
        Ok(file)
    }
}

/// The capture queue calls sync on its one-second timer, including when
/// idle, and close on shutdown. Any I/O error ends this writer's capture.
pub struct SegmentWriter {
    dir: PathBuf,
    directory: Directory,
    file: File,
    rotation: Rotation,
    header: Vec<u8>,
    index: u64,
    written: u64,
    opened: Instant,
    sequence: Option<u64>,
    synced: Option<u64>,
    dirty: bool,
    failed: bool,
    health: Option<spool_health::Counter>,
    watch: Option<live_stream::Watch>,
}

impl SegmentWriter {
    /// Header contains a section and its initial interfaces, repeated at
    /// every rotation. Never reopen a predecessor for writing.
    pub fn open(
        dir: impl Into<PathBuf>,
        rotation: Rotation,
        header: Vec<u8>,
        daemon_read: bool,
    ) -> io::Result<Self> {
        let dir = dir.into();
        let directory = Directory::open(&dir, daemon_read)?;
        let index = segments(&dir)?
            .last()
            .copied()
            .map(next)
            .transpose()?
            .unwrap_or(0);
        let file = directory.create(&name(index))?;
        let mut writer = Self {
            health: spool_health::counter(&dir),
            dir,
            directory,
            file,
            rotation,
            header,
            index,
            written: 0,
            opened: Instant::now(),
            sequence: None,
            synced: None,
            dirty: false,
            failed: false,
            watch: None,
        };
        writer.start()?;
        Ok(writer)
    }

    fn start(&mut self) -> io::Result<()> {
        let header = std::mem::take(&mut self.header);
        self.write(&header)?;
        self.header = header;
        Ok(())
    }

    fn check(&self) -> io::Result<()> {
        if self.failed {
            Err(io::Error::other("capture writer failed"))
        } else {
            Ok(())
        }
    }

    fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.check()?;
        let mut health = self.health.as_ref().map(|counter| counter.lock().unwrap());
        self.failed = true;
        self.file.write_all(bytes)?;
        self.failed = false;
        self.written += bytes.len() as u64;
        self.dirty = true;
        if let Some(health) = &mut health {
            health.captured_line(self.index, bytes.len() as u64);
        }
        Ok(())
    }

    /// A metadata block has no packet sequence of its own.
    pub fn record(&mut self, block: &[u8]) -> io::Result<()> {
        if self.written > self.header.len() as u64
            && (self.written.saturating_add(block.len() as u64) > self.rotation.max_bytes
                || self.opened.elapsed() >= self.rotation.max_age)
        {
            self.finish()?;
            self.index = next(self.index)?;
            self.file = self.directory.create(&name(self.index))?;
            self.opened = Instant::now();
            self.written = 0;
            self.failed = false;
            self.start()?;
        }
        self.write(block)
    }

    pub fn append(&mut self, sequence: u64, block: &[u8]) -> io::Result<()> {
        self.record(block)?;
        self.sequence = Some(sequence);
        Ok(())
    }

    /// The stream is watched from `at` on. Preserve the outage until the
    /// statistics block carrying it is durable.
    pub fn resume_gap(
        &mut self,
        clock: crate::Clock,
        at: Timestamp,
        encode: impl FnOnce(Gap) -> io::Result<Vec<u8>>,
        stream: &str,
    ) -> io::Result<()> {
        if let Some(unable) = live_stream::stored_unable(&self.dir)? {
            let block = encode(Gap {
                stream: stream.into(),
                start: Some(unable.since),
                end: Some(at.max(unable.since)),
                reason: unable.outage.as_str().into(),
                sequence: None,
            })?;
            self.record(&block)?;
            self.sync()?;
        }
        self.watch = Some(live_stream::Watch::begin(clock, &self.dir, at)?);
        Ok(())
    }

    pub fn sync(&mut self) -> io::Result<()> {
        self.check()?;
        if self.dirty {
            self.failed = true;
            self.file.sync_data()?;
            self.failed = false;
            self.dirty = false;
            self.synced = self.sequence;
        }
        Ok(())
    }

    pub fn synced_sequence(&self) -> Option<u64> {
        self.synced
    }

    fn finish(&mut self) -> io::Result<()> {
        self.sync()?;
        // Nothing may append after publishing a close marker, even if
        // opening the successor fails.
        self.failed = true;
        self.directory.create(&marker(self.index))?;
        Ok(())
    }

    pub fn close(mut self) -> io::Result<()> {
        self.finish()
    }
}

/// Cursor outside the append cursor names the last *admitted* part. The
/// append offset starts again at each rotation, the part index only when
/// the capture UUID changes.
#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct Cursor {
    segment: u64,
    inner: Value,
    capture_uuid: Option<String>,
    pub(super) material: Option<MaterialId>,
    through: usize,
    part_index: u32,
}

pub struct Segments {
    spool: PathBuf,
    input: InputRef,
    more: bool,
    staged: Option<InputAccess>,
    read: Option<SpoolRead>,
    next_offer: Option<Instant>,
}

impl Segments {
    pub fn new(spool: PathBuf, input: InputRef) -> Self {
        Self {
            spool,
            input,
            more: false,
            staged: None,
            read: None,
            next_offer: None,
        }
    }
}

// A resumed part must retain its section facts without prepending synthetic
// bytes: producer retries reconstruct the exact contiguous range from disk.
// A damaged header remains a parser record, not an acquisition failure.
fn section(path: &Path, access: &InputAccess) -> io::Result<Value> {
    let mut file = access.open(path)?;
    let mut bytes = Vec::new();
    (&mut file).take(8).read_to_end(&mut bytes)?;
    if let Ok(Some(length)) = pcapng::block_len(&bytes) {
        file.take((length - 8) as u64).read_to_end(&mut bytes)?;
        if let Ok(Some((pcapng::Block::Section { metadata }, _))) = pcapng::decode(&bytes, true) {
            return Ok(serde_json::from_str(&metadata).unwrap_or(Value::Null));
        }
    }
    Ok(Value::Null)
}

impl Reader for Segments {
    fn stage_from(&mut self, access: InputAccess) -> Result<(), String> {
        self.staged = Some(access);
        Ok(())
    }

    fn spool(&self) -> Option<spool_health::Spool> {
        Some(spool_health::Spool::Pcapng)
    }

    fn has_more(&self) -> bool {
        self.more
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
            && !self.spool.join(marker(segment)).exists()
            && !self.spool.join(name(next)).exists()
            && live_stream::small_tail(&self.spool.join(name(segment)), cursor)
        {
            return Ok(ControlFlow::Break(deadline));
        }
        let acquired = self.poll(clock, cursor)?;
        self.next_offer = live_stream::next_offer(now, &acquired, self.more);
        Ok(ControlFlow::Continue(acquired))
    }

    fn poll(&mut self, clock: crate::Clock, cursor: &Value) -> Result<Acquired, DriverError> {
        self.more = false;
        let previous: Cursor = super::decode_cursor(cursor)?;
        let access = self.staged.as_ref().unwrap_or(&InputAccess::Local);
        let present = match live_stream::indexes(&self.spool, ".pcapng", access) {
            Ok(indexes) => indexes,
            Err(e) if self.staged.is_none() && e.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(e) => return Err(DriverError::file(&self.spool, e)),
        };
        // Local rotation numbers are consecutive. Advancing past a missing
        // file would let cleanup delete it unread if it returns. A committed
        // segment itself can already be retired, and a stage can be a subset.
        let mut last = previous.material.map(|_| previous.segment);
        for &segment in present.iter().filter(|&&s| s >= previous.segment) {
            if self.staged.is_none()
                && let Some(expected) = last.and_then(|index| index.checked_add(1))
                && segment > expected
            {
                return Err(DriverError::Read(format!(
                    "spool segment {expected} is missing"
                )));
            }
            last = Some(segment);
            let later = present.last().is_some_and(|&last| last > segment);
            let closed = later
                || match access.metadata(&self.spool.join(marker(segment))) {
                    Ok(_) => true,
                    Err(e) if e.kind() == io::ErrorKind::NotFound => false,
                    Err(e) => return Err(e.into()),
                };
            let path = self.spool.join(name(segment));
            let mut inner = if previous.segment == segment {
                previous.inner.clone()
            } else {
                Value::Null
            };
            // Closing changes the interpretation of an unchanged partial
            // suffix. Invalidate only the append reader's unchanged shortcut.
            if closed && inner.u64("offset") < inner.u64("size") {
                inner["size"] = json!(0);
            }
            let file = AppendFile {
                path: path.clone(),
                host: self.input.host.clone(),
                framer: crate::Framer::incremental(pcapng::frame_active),
            };
            let closed_eof = closed.then(|| crate::Framer::incremental(pcapng::frame));
            let mut acquired =
                file.acquire_spooled(clock, &inner, &mut self.read, access, closed_eof)?;
            acquired.input = self.input.clone();
            let Some(material) = acquired.material.as_mut() else {
                if acquired.observation.unavailable.is_none() && later {
                    continue;
                }
                acquired.cursor_without_material = cursor.clone();
                return Ok(acquired);
            };
            let metadata = section(&path, access)?;
            let capture_uuid = metadata.str("capture_uuid").map(str::to_owned);
            let continuing = previous.material.is_some()
                && (segment == previous.segment
                    || (capture_uuid.is_some() && capture_uuid == previous.capture_uuid));
            material.previous_part = if continuing { previous.material } else { None };
            material.part_index = if continuing {
                previous
                    .part_index
                    .checked_add(1)
                    .ok_or_else(|| DriverError::Cursor("capture part index exhausted".into()))?
            } else {
                0
            };
            if continuing {
                material.manifest.previous_through = Some(previous.through as u64);
            }
            material.manifest.media_type = Some("application/x-pcapng".into());
            material.manifest.details.insert("section".into(), metadata);
            material
                .manifest
                .details
                .insert("segment".into(), json!(segment));
            let offset = material.manifest.file_offset.unwrap_or(0);
            material.manifest.order_base = Some(((segment << 40) | offset) as i64);
            material.reading_order = super::reading_order(&material.manifest);
            let inner_cursor = material.cursor_at.clone();
            let id = material.id;
            let part_index = material.part_index;
            material.cursor_at = std::sync::Arc::new(move |end| {
                Ok(serde_json::to_value(Cursor {
                    segment,
                    inner: inner_cursor(end)?,
                    capture_uuid: capture_uuid.clone(),
                    material: Some(id),
                    through: end,
                    part_index,
                })
                .expect("cursor serializes"))
            });
            acquired.revision = RevisionChange::Appended;
            self.more = later
                || (closed
                    && acquired.observation.size.is_some_and(|size| {
                        offset.saturating_add(material.records.last().map_or(0, |r| r.1 as u64))
                            < size
                    }));
            return Ok(acquired);
        }
        Ok(Acquired::without_material(
            self.input.clone(),
            sinex_model::ObservationFacts {
                observed_at: Some(clock()),
                changed: false,
                ..Default::default()
            },
            cursor.clone(),
        ))
    }

    fn committed(&mut self, committed: &Value) -> Result<usize, DriverError> {
        // Even an operator-granted stage reads originals it does not own.
        if self.staged.is_some() {
            return Ok(0);
        }
        let Ok(state) = serde_json::from_value::<Cursor>(committed.clone()) else {
            return Ok(0);
        };
        if state.material.is_none() || state.segment == 0 {
            return Ok(0);
        }
        let mut removed = 0;
        for segment in segments(&self.spool)?
            .into_iter()
            .take_while(|&s| s < state.segment)
        {
            let path = self.spool.join(name(segment));
            if committed.array("keep_files").is_some_and(|paths| {
                paths.iter().any(|p| {
                    serde_json::from_value::<Vec<u8>>(p.clone())
                        .is_ok_and(|keep| keep == path.as_os_str().as_bytes())
                })
            }) {
                continue;
            }
            let marker = self.spool.join(marker(segment));
            match std::fs::remove_file(marker) {
                Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e.into()),
                _ => {}
            }
            std::fs::remove_file(path)?;
            removed += 1;
        }
        if removed > 0 {
            File::open(&self.spool)?.sync_all()?;
        }
        Ok(removed)
    }
}

#[cfg(test)]
mod tests;
