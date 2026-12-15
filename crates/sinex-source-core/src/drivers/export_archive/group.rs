//! One forward archive traversal shared by compatible bindings.
use super::{Container, DriverError, ExportArchive, Framing, TAR_HEAD, file_name, is_tar};
mod records;
use crate::drivers::{Acquired, MaterialSink, NewMaterial, StoredBytes};
use crate::shared_pass::{SharedReadStart, StoredFile};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sinex_model::{Class, MaterialId, ObservationFacts, RevisionChange};
use std::io::{BufRead, BufReader, Read, Seek};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Capture {
    pub class: Class,
    pub blob: String,
    pub length: u64,
    pub container: Container,
    pub reading_order_base: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Cursor {
    pub capture: Capture,
    pub size: u64,
    pub mtime_ns: i128,
    pub ctime_ns: Option<i128>,
    pub inode: u64,
    /// The file system's stable identity ([`crate::drivers::file_system_id`]).
    /// Cursors written before it was recorded held a per-mount device
    /// number under another name and leave it unknown; their file is then
    /// matched by inode, size and times alone.
    #[serde(default)]
    pub file_system: Option<u64>,
    /// Archive file member, then the next record within that member.
    pub member: usize,
    pub record: usize,
    /// Compact record bytes in preceding selected members, for stable reading order.
    pub order_offset: u64,
    pub material: Option<MaterialId>,
    pub part_index: u32,
    pub original_material: Option<MaterialId>,
    pub done: bool,
    /// The record of `member` the current part starts at.
    pub part_start: usize,
    /// How many bytes of the current part were admitted.
    pub through: usize,
}

impl crate::shared_pass::SharedPass for ExportArchive {
    fn path(&self) -> &std::path::Path {
        &self.path
    }

    fn resume(
        &self,
        cursor: &Value,
        facts: &ObservationFacts,
        class: Class,
    ) -> Result<SharedReadStart, DriverError> {
        let Some(cursor) =
            Cursor::parse(cursor)?.filter(|c| c.same_file(facts) && c.capture.class == class)
        else {
            return Ok(SharedReadStart::Read(None));
        };
        if cursor.done {
            return Ok(SharedReadStart::Finished);
        }
        Ok(SharedReadStart::Read(Some(StoredFile {
            blob: cursor.capture.blob,
            length: cursor.capture.length,
            material: cursor.original_material,
        })))
    }

    fn route(&self, cursor: Value, class: Class) -> Route {
        Route {
            class,
            driver: self.clone(),
            cursor,
        }
    }

    fn member_selection(&self) -> Option<fn(&str) -> bool> {
        Some(self.select)
    }
}

/// One member of an archive, as the archive's own listing names it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListedMember {
    pub name: String,
    /// The member's decoded size, when the listing states it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
}

/// The container the file at `path` is and its members, from the archive's
/// own listing: a ZIP's central directory, read without decompressing any
/// member, or a tar's headers. A gzip-compressed file or a plain file is one
/// member named after the file. Directories are not members.
pub fn members(path: &std::path::Path) -> Result<(Container, Vec<ListedMember>), DriverError> {
    let file = std::fs::File::open(path).map_err(|e| DriverError::file(path, e))?;
    let opened = Opened::new(Input::Seekable(Box::new(file)), Arc::new(AtomicU64::new(0)))?;
    let container = opened.container;
    let mut out = Vec::new();
    match container {
        Container::Zip => {
            let reader = opened
                .seekable
                .ok_or_else(|| DriverError::Read("a ZIP opened without random access".into()))?;
            let mut archive = zip::ZipArchive::new(reader).map_err(DriverError::from)?;
            for index in 0..archive.len() {
                let entry = archive.by_index_raw(index).map_err(DriverError::from)?;
                if entry.is_dir() {
                    continue;
                }
                out.push(ListedMember {
                    name: entry.name().to_owned(),
                    size: Some(entry.size()),
                });
            }
        }
        Container::Tar | Container::TarGzip => {
            let mut archive = tar::Archive::new(opened.reader);
            for entry in archive.entries().map_err(DriverError::from)? {
                let entry = entry.map_err(DriverError::from)?;
                if !entry.header().entry_type().is_file() {
                    continue;
                }
                out.push(ListedMember {
                    name: entry
                        .path()
                        .map_err(DriverError::from)?
                        .to_string_lossy()
                        .into_owned(),
                    size: Some(entry.size()),
                });
            }
        }
        Container::Gzip => out.push(ListedMember {
            name: file_name(path),
            size: None,
        }),
        Container::Stateless => out.push(ListedMember {
            name: file_name(path),
            size: std::fs::metadata(path).ok().map(|m| m.len()),
        }),
    }
    Ok((container, out))
}

impl Cursor {
    fn parse(value: &Value) -> Result<Option<Self>, DriverError> {
        if value.is_null() {
            return Ok(None);
        }
        serde_json::from_value(value.clone())
            .map(Some)
            .map_err(|e| DriverError::Cursor(e.to_string()))
    }

    fn same_file(&self, facts: &ObservationFacts) -> bool {
        Some(self.size) == facts.size
            && Some(self.mtime_ns) == facts.mtime_ns
            && self.ctime_ns == facts.ctime_ns
            && Some(self.inode) == facts.inode
            && self
                .file_system
                .is_none_or(|system| Some(system) == facts.device)
    }
}

/// One binding's part in a pass.
pub struct Route {
    class: Class,
    driver: ExportArchive,
    cursor: Value,
}

#[derive(Debug, Default)]
pub struct ArchivePassStats {
    /// Bytes read from the decoded tar/gzip stream or selected ZIP members.
    pub decoded_bytes: u64,
    pub zip_staging_bytes: u64,
    pub member_staging_bytes: u64,
    pub record_bytes_stored: u64,
}

type Emit<'a> = dyn FnMut(usize, Result<Acquired, DriverError>) -> Result<bool, DriverError> + 'a;

/// Archive input keeps ZIP's real random-access requirement explicit.
/// A member's index, name, the decoded size its archive declares, and its bytes.
type MemberVisitor<'a> =
    dyn FnMut(usize, String, Option<u64>, &mut dyn Read) -> Result<(), DriverError> + 'a;

/// The most bytes of one member an indexed-document framing holds in memory.
/// A member that decodes to more (a compression bomb, an oversized export
/// file) fails rather than exhausting memory.
pub const MAX_INDEXED_DOCUMENT_BYTES: u64 = 512 << 20;

pub trait ReadSeek: Read + Seek + Send {}
impl<T: Read + Seek + Send> ReadSeek for T {}
pub enum Input {
    Sequential(Box<dyn Read + Send>),
    Seekable(Box<dyn ReadSeek>),
}

/// Read already-stored bytes. The caller groups only compatible privacy/acquisition
/// contexts and installs the original blob once. Each callback is completed before reading
/// further, so admission supplies backpressure. A false result stops only that route.
#[allow(clippy::too_many_arguments)]
pub fn read_input(
    input: Input,
    blob: String,
    length: u64,
    facts: ObservationFacts,
    stop: Arc<AtomicBool>,
    routes: Vec<Route>,
    sink: &dyn MaterialSink,
    emit: &mut Emit<'_>,
) -> Result<ArchivePassStats, DriverError> {
    if routes.is_empty() {
        return Ok(ArchivePassStats::default());
    }
    if routes.iter().any(|r| r.class == Class::Sealed) && routes.len() != 1 {
        return Err(DriverError::InvalidMaterial(
            "sealed bindings require independent material keys and traversals".into(),
        ));
    }
    let input = match input {
        Input::Sequential(reader) => Input::Sequential(Box::new(Cancellable {
            reader,
            stop: Arc::clone(&stop),
        })),
        Input::Seekable(reader) => Input::Seekable(Box::new(Cancellable {
            reader,
            stop: Arc::clone(&stop),
        })),
    };
    let decoded = Arc::new(AtomicU64::new(0));
    let opened = Opened::new(input, Arc::clone(&decoded))?;
    if routes[0].class == Class::Sealed
        && opened.container == Container::Zip
        && opened.seekable.is_none()
    {
        return Err(DriverError::InvalidMaterial(
            "sealed ZIP needs a stored random-access reader; plaintext is never staged".into(),
        ));
    }
    let capture = Capture {
        class: routes[0].class,
        blob,
        length,
        container: opened.container,
        reading_order_base: i64::try_from(facts.mtime_ns.unwrap_or(0)).unwrap_or(i64::MAX),
    };
    let mut context = Context {
        capture,
        facts,
        routes: Vec::new(),
        sink,
        emit,
        member_names: std::collections::BTreeMap::new(),
        member_duplicate: 0,
        work: ArchivePassStats::default(),
        stop: Arc::clone(&stop),
    };
    for route in routes {
        let previous = Cursor::parse(&route.cursor)?;
        let continuing = previous.as_ref().is_some_and(|c| {
            c.capture.class == context.capture.class
                && c.capture.blob == context.capture.blob
                && c.capture.length == context.capture.length
                && c.capture.container == context.capture.container
        });
        let mut cursor = if continuing {
            previous.expect("continuing")
        } else {
            Cursor {
                capture: context.capture.clone(),
                size: context.facts.size.unwrap_or(0),
                mtime_ns: context.facts.mtime_ns.unwrap_or(0),
                ctime_ns: context.facts.ctime_ns,
                inode: context.facts.inode.unwrap_or(0),
                file_system: context.facts.device,
                member: 0,
                record: 0,
                order_offset: 0,
                material: None,
                part_index: 0,
                original_material: None,
                done: false,
                part_start: 0,
                through: 0,
            }
        };
        cursor.size = context.facts.size.unwrap_or(0);
        cursor.mtime_ns = context.facts.mtime_ns.unwrap_or(0);
        cursor.ctime_ns = context.facts.ctime_ns;
        cursor.inode = context.facts.inode.unwrap_or(0);
        cursor.file_system = context.facts.device;
        let revision = if route.cursor.is_null() {
            RevisionChange::Snapshot
        } else {
            RevisionChange::Replaced
        };
        context.routes.push(RouteState {
            driver: route.driver,
            cursor,
            active: true,
        });
        let index = context.routes.len() - 1;
        // A continuing route reads on from its cursor: records of a part only
        // partly admitted are read again from the stored archive into a new part.
        if !continuing {
            context.original(index, revision)?;
        }
    }
    let path = context.routes[0].driver.path.clone();
    let mut zip_staging = 0;
    opened
        .visit(
            &path,
            Arc::clone(&decoded),
            &mut |member, name, declared, input| {
                if stop.load(Ordering::Relaxed) {
                    return Err(DriverError::Cancelled);
                }
                context.member(member, name, declared, input)
            },
            &mut zip_staging,
        )
        .map_err(|error| {
            if stop.load(Ordering::Relaxed) {
                DriverError::Cancelled
            } else {
                error
            }
        })?;
    context.work.zip_staging_bytes = zip_staging;
    context.work.decoded_bytes = decoded.load(Ordering::Relaxed);
    for index in 0..context.routes.len() {
        if !context.routes[index].active {
            continue;
        }
        let state = &mut context.routes[index];
        state.cursor.done = true;
        let acquired = Acquired {
            memory: None,
            input: state.driver.input(),
            observation: ObservationFacts {
                changed: false,
                ..context.facts.clone()
            },
            revision: RevisionChange::Same,
            material: None,
            cursor_without_material: json!(state.cursor),
        };
        (context.emit)(index, Ok(acquired))?;
    }
    Ok(context.work)
}

struct RouteState {
    driver: ExportArchive,
    cursor: Cursor,
    active: bool,
}
struct Context<'a, 'b> {
    capture: Capture,
    facts: ObservationFacts,
    routes: Vec<RouteState>,
    sink: &'a dyn MaterialSink,
    emit: &'a mut Emit<'b>,
    member_names: std::collections::BTreeMap<String, u64>,
    member_duplicate: u64,
    work: ArchivePassStats,
    stop: Arc<AtomicBool>,
}

impl Context<'_, '_> {
    fn original(&mut self, index: usize, revision: RevisionChange) -> Result<(), DriverError> {
        let state = &mut self.routes[index];
        let id = MaterialId::new();
        state.cursor.material = Some(id);
        state.cursor.original_material = Some(id);
        let after = json!(state.cursor);
        let manifest = sinex_model::Manifest::from_json(json!({"role": "original-archive",
            "path": state.driver.path, "host": state.driver.host, "container": self.capture.container, "class": self.capture.class}));
        let acquired = Acquired {
            memory: None,
            input: state.driver.input(),
            observation: self.facts.clone(),
            revision,
            material: Some(NewMaterial {
                id,
                bytes: Vec::new(),
                stored: Some(StoredBytes::Blob {
                    name: self.capture.blob.clone(),
                    length: self.capture.length,
                    records: None,
                }),
                records: Vec::new(),
                part_index: 0,
                previous_part: None,
                reading_order: crate::drivers::reading_order(&manifest),
                manifest,
                cursor_at: Box::new({
                    let cursor = move |_| after.clone();
                    move |end| Ok(cursor(end))
                }),
                aligned: false,
                removed: Vec::new(),

                owned_files: Vec::new(),
            }),
            cursor_without_material: Value::Null,
        };
        state.active = (self.emit)(index, Ok(acquired))?;
        Ok(())
    }

    fn member(
        &mut self,
        member: usize,
        name: String,
        declared: Option<u64>,
        reader: &mut dyn Read,
    ) -> Result<(), DriverError> {
        let duplicate = self.member_names.entry(name.clone()).or_default();
        self.member_duplicate = *duplicate;
        *duplicate = duplicate.checked_add(1).ok_or_else(|| {
            DriverError::Cursor("archive member duplicate number exceeds u64".into())
        })?;
        let single = matches!(
            self.capture.container,
            Container::Gzip | Container::Stateless
        );
        let indices: Vec<usize> = self
            .routes
            .iter()
            .enumerate()
            .filter(|(_, s)| {
                s.active
                    && !s.cursor.done
                    && member >= s.cursor.member
                    && (single || (s.driver.select)(&name))
            })
            .map(|(i, _)| i)
            .collect();
        if indices.is_empty() {
            return Ok(());
        }
        let mut framings = Vec::new();
        for &index in &indices {
            let framing = self.routes[index].driver.framing;
            if !framings.contains(&framing) {
                framings.push(framing);
            }
        }
        if framings.len() == 1 {
            return self.framed(member, &name, declared, reader, &indices, framings[0]);
        }
        // Only overlapping selectors with different framers need independent readers.
        // Keep one private, unlinked member file; its decoded bytes are never re-extracted.
        let mut staged = tempfile::tempfile().map_err(DriverError::from)?;
        self.work.member_staging_bytes +=
            std::io::copy(reader, &mut staged).map_err(DriverError::from)?;
        for framing in framings {
            staged.rewind().map_err(DriverError::from)?;
            let selected: Vec<usize> = indices
                .iter()
                .copied()
                .filter(|&i| self.routes[i].driver.framing == framing)
                .collect();
            self.framed(member, &name, declared, &mut staged, &selected, framing)?;
        }
        Ok(())
    }

    fn framed(
        &mut self,
        member: usize,
        name: &str,
        declared: Option<u64>,
        reader: &mut dyn Read,
        indices: &[usize],
        framing: Framing,
    ) -> Result<(), DriverError> {
        if let Framing::IndexedDocument { index, .. } = framing {
            let limit = declared.map_or(MAX_INDEXED_DOCUMENT_BYTES, |declared| {
                declared.min(MAX_INDEXED_DOCUMENT_BYTES)
            });
            let mut bytes = Vec::new();
            if let Err(error) = reader.take(limit + 1).read_to_end(&mut bytes) {
                return self.refuse_member(name, indices, error.into());
            }
            if bytes.len() as u64 > limit {
                let reason = match declared {
                    Some(declared) if declared < MAX_INDEXED_DOCUMENT_BYTES => format!(
                        "member decodes to more than the {declared} bytes its archive declares"
                    ),
                    _ => format!(
                        "member exceeds the {MAX_INDEXED_DOCUMENT_BYTES}-byte limit of a document read whole"
                    ),
                };
                return self.refuse_member(name, indices, DriverError::InvalidMaterial(reason));
            }
            if self.stop.load(Ordering::Relaxed) {
                return Err(DriverError::Cancelled);
            }
            if !bytes.is_empty() {
                let mut details = serde_json::Map::new();
                let ranges = match index(&bytes) {
                    Ok(document) => {
                        if !document.metadata.is_empty() {
                            details.insert("file_metadata_ranges".into(), json!(document.metadata));
                        }
                        document.records
                    }
                    Err(_) => {
                        details.insert("file_framing_failed".into(), json!(true));
                        vec![(0, bytes.len())]
                    }
                };
                if !ranges.is_empty() {
                    self.part(member, name, indices, 0, 0, &bytes, &ranges, Some(&details))?;
                }
            }
            return self.complete_member(member, indices, bytes.len() as u64);
        }
        let budget = indices
            .iter()
            .map(|&i| self.routes[i].driver.part_bytes.max(1))
            .min()
            .expect("selected route");
        let mut bytes = Vec::new();
        let mut ranges = Vec::new();
        let mut ordinal = 0;
        let mut start = 0;
        let mut byte_position = 0u64;
        let mut part_offset = 0u64;
        let result = records::visit(reader, framing, budget, &mut |record| {
            if self.stop.load(Ordering::Relaxed) {
                return Err(DriverError::Cancelled);
            }
            byte_position = byte_position
                .checked_add(record.len() as u64)
                .ok_or_else(|| DriverError::Cursor("archive reading order exceeds u64".into()))?;
            let begin = bytes.len();
            bytes.extend_from_slice(&record);
            ranges.push((begin, bytes.len()));
            ordinal += 1;
            if bytes.len() >= budget || ranges.len() >= crate::Limits::default().max_events {
                self.part(
                    member,
                    name,
                    indices,
                    start,
                    part_offset,
                    &bytes,
                    &ranges,
                    None,
                )?;
                bytes.clear();
                ranges.clear();
                start = ordinal;
                part_offset = byte_position;
            }
            Ok(())
        });
        if let Err(error) = result {
            return self.refuse_member(name, indices, error);
        }
        if !ranges.is_empty() {
            self.part(
                member,
                name,
                indices,
                start,
                part_offset,
                &bytes,
                &ranges,
                None,
            )?;
        }
        self.complete_member(member, indices, byte_position)
    }

    fn refuse_member(
        &mut self,
        name: &str,
        indices: &[usize],
        error: DriverError,
    ) -> Result<(), DriverError> {
        if matches!(error, DriverError::Cancelled) {
            return Err(error);
        }
        let reason = error.to_string();
        for &index in indices {
            if self.routes[index].active {
                (self.emit)(index, Err(DriverError::Read(format!("{name}: {reason}"))))?;
                self.routes[index].active = false;
            }
        }
        Ok(())
    }

    fn complete_member(
        &mut self,
        member: usize,
        indices: &[usize],
        byte_position: u64,
    ) -> Result<(), DriverError> {
        for &index in indices {
            if self.routes[index].active {
                self.routes[index].cursor.order_offset = self.routes[index]
                    .cursor
                    .order_offset
                    .checked_add(byte_position)
                    .ok_or_else(|| {
                        DriverError::Cursor("archive reading order exceeds u64".into())
                    })?;
                self.routes[index].cursor.member = member + 1;
                self.routes[index].cursor.record = 0;
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn part(
        &mut self,
        member: usize,
        name: &str,
        indices: &[usize],
        start: usize,
        part_offset: u64,
        bytes: &[u8],
        ranges: &[(usize, usize)],
        details: Option<&serde_json::Map<String, Value>>,
    ) -> Result<(), DriverError> {
        let eligible: Vec<usize> = indices
            .iter()
            .copied()
            .filter(|&i| {
                let state = &self.routes[i];
                state.active
                    && (state.cursor.member != member || state.cursor.record < start + ranges.len())
            })
            .collect();
        if eligible.is_empty() {
            return Ok(());
        }
        let blob = self.sink.put(bytes).map_err(DriverError::Store)?;
        self.work.record_bytes_stored += bytes.len() as u64;
        for index in eligible {
            let state = &mut self.routes[index];
            let skip = if state.cursor.member == member {
                state.cursor.record.saturating_sub(start).min(ranges.len())
            } else {
                0
            };
            let records = ranges[skip..].to_vec();
            let id = MaterialId::new();
            let previous_part = state.cursor.material;
            let part_index = state.cursor.part_index + 1;
            let mut after = state.cursor.clone();
            after.material = Some(id);
            after.part_index = part_index;
            after.member = member;
            after.record = start + ranges.len();
            after.part_start = start + skip;
            after.through = bytes.len();
            let ends: Vec<usize> = records.iter().map(|&(_, end)| end).collect();
            let cursor_base = after.clone();
            let path = if self.capture.container == Container::Gzip {
                let name = file_name(&state.driver.path);
                name.strip_suffix(".gz").unwrap_or(&name).to_owned()
            } else {
                name.to_owned()
            };
            let mut manifest = sinex_model::Manifest::from_json(json!({"role": "records",
                "source_container": self.capture.container, "path": state.driver.path, "host": state.driver.host,
                "framing": state.driver.framing.name(), "records": records, "order_base": after.capture.reading_order_base.saturating_add(i64::try_from(after.order_offset.saturating_add(part_offset)).unwrap_or(i64::MAX)),
                "members": [{"path": path, "member_index": member, "member_duplicate": self.member_duplicate, "stream_offset": 0, "length": bytes.len(), "record_start": after.part_start}]}));
            if let Some(details) = details {
                manifest.details.extend(details.clone());
            }
            let acquired = Acquired {
                memory: None,
                input: state.driver.input(),
                observation: ObservationFacts {
                    changed: false,
                    ..self.facts.clone()
                },
                revision: RevisionChange::Same,
                material: Some(NewMaterial {
                    id,
                    bytes: bytes.to_vec(),
                    stored: Some(StoredBytes::Blob {
                        name: blob.clone(),
                        length: bytes.len() as u64,
                        records: None,
                    }),
                    records,
                    part_index,
                    previous_part,
                    reading_order: crate::drivers::reading_order(&manifest),
                    manifest,
                    cursor_at: Box::new({
                        let cursor = move |end| {
                            let mut cursor = cursor_base.clone();
                            cursor.record =
                                cursor.part_start + ends.partition_point(|&at| at <= end);
                            cursor.through = end;
                            json!(cursor)
                        };
                        move |end| Ok(cursor(end))
                    }),
                    aligned: false,
                    removed: Vec::new(),

                    owned_files: Vec::new(),
                }),
                cursor_without_material: Value::Null,
            };
            if (self.emit)(index, Ok(acquired))? {
                state.cursor = after;
            } else {
                state.active = false;
            }
        }
        if !self
            .routes
            .iter()
            .any(|state| state.active && !state.cursor.done)
        {
            return Err(DriverError::Cancelled);
        }
        Ok(())
    }
}

struct Opened {
    container: Container,
    reader: Box<dyn Read + Send>,
    seekable: Option<Box<dyn ReadSeek>>,
}
impl Opened {
    fn new(input: Input, count: Arc<AtomicU64>) -> Result<Self, DriverError> {
        let reader = match input {
            Input::Sequential(reader) => reader,
            Input::Seekable(reader) => {
                let mut reader = BufReader::with_capacity(65536, reader);
                let head = reader.fill_buf().map_err(DriverError::from)?;
                if head.starts_with(b"PK\x03\x04") || head.starts_with(b"PK\x05\x06") {
                    return Ok(Self {
                        container: Container::Zip,
                        reader: Box::new(std::io::empty()),
                        seekable: Some(Box::new(reader)),
                    });
                }
                Box::new(reader) as Box<dyn Read + Send>
            }
        };
        let (head, reader) = read_head(reader).map_err(DriverError::from)?;
        let reader = BufReader::with_capacity(65536, reader);
        let container = if head.starts_with(b"PK\x03\x04") || head.starts_with(b"PK\x05\x06") {
            Container::Zip
        } else if is_tar(&head) {
            Container::Tar
        } else if head.starts_with(&[0x1f, 0x8b]) {
            Container::Gzip
        } else {
            Container::Stateless
        };
        if container == Container::Gzip {
            let (head, decoded) = read_head(Counted {
                reader: flate2::read::MultiGzDecoder::new(reader),
                count,
            })
            .map_err(DriverError::from)?;
            let container = if is_tar(&head) {
                Container::TarGzip
            } else {
                Container::Gzip
            };
            Ok(Self {
                container,
                seekable: None,
                reader: Box::new(BufReader::with_capacity(65536, decoded)),
            })
        } else if container == Container::Zip {
            Ok(Self {
                container,
                seekable: None,
                reader: Box::new(reader),
            })
        } else {
            Ok(Self {
                container,
                seekable: None,
                reader: Box::new(Counted { reader, count }),
            })
        }
    }

    fn visit(
        self,
        path: &std::path::Path,
        count: Arc<AtomicU64>,
        visit: &mut MemberVisitor<'_>,
        zip_staged: &mut u64,
    ) -> Result<(), DriverError> {
        let mut input = self.reader;
        match self.container {
            Container::Tar | Container::TarGzip => {
                let mut archive = tar::Archive::new(input);
                let mut member = 0;
                for entry in archive.entries().map_err(DriverError::from)? {
                    let mut entry = entry.map_err(DriverError::from)?;
                    if !entry.header().entry_type().is_file() {
                        continue;
                    }
                    let name = entry
                        .path()
                        .map_err(DriverError::from)?
                        .to_string_lossy()
                        .into_owned();
                    let declared = entry.size();
                    visit(member, name, Some(declared), &mut entry)?;
                    member += 1;
                }
            }
            Container::Zip => {
                let reader: Box<dyn ReadSeek> = match self.seekable {
                    Some(reader) => reader,
                    None => {
                        let mut file = tempfile::tempfile().map_err(DriverError::from)?;
                        *zip_staged +=
                            std::io::copy(&mut input, &mut file).map_err(DriverError::from)?;
                        file.rewind().map_err(DriverError::from)?;
                        Box::new(file)
                    }
                };
                let mut archive = zip::ZipArchive::new(reader).map_err(DriverError::from)?;
                for member in 0..archive.len() {
                    let entry = archive.by_index(member).map_err(DriverError::from)?;
                    if entry.is_dir() {
                        continue;
                    }
                    let name = entry.name().to_owned();
                    let declared = entry.size();
                    let mut entry = Counted {
                        reader: entry,
                        count: Arc::clone(&count),
                    };
                    visit(member, name, Some(declared), &mut entry)?;
                }
            }
            Container::Gzip | Container::Stateless => {
                visit(0, file_name(path), None, &mut input)?;
            }
        }
        Ok(())
    }
}
/// A stream with its already read head put back in front.
type Replayed<R> = std::io::Chain<std::io::Cursor<Vec<u8>>, R>;

/// The first bytes of a stream, as many as recognising a container needs, and
/// a reader that still yields them. One read of a pipe or a decoder can return
/// fewer.
fn read_head<R: Read>(mut reader: R) -> std::io::Result<(Vec<u8>, Replayed<R>)> {
    let mut head = Vec::with_capacity(TAR_HEAD);
    reader
        .by_ref()
        .take(TAR_HEAD as u64)
        .read_to_end(&mut head)?;
    Ok((head.clone(), std::io::Cursor::new(head).chain(reader)))
}

struct Counted<R> {
    reader: R,
    count: Arc<AtomicU64>,
}
impl<R: Read> Read for Counted<R> {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        let n = self.reader.read(bytes)?;
        self.count.fetch_add(n as u64, Ordering::Relaxed);
        Ok(n)
    }
}

struct Cancellable<R> {
    reader: R,
    stop: Arc<AtomicBool>,
}
impl<R: Read> Read for Cancellable<R> {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        if self.stop.load(Ordering::Relaxed) {
            return Err(std::io::Error::other("archive read cancelled"));
        }
        self.reader.read(bytes)
    }
}

impl<R: Read + Seek> Seek for Cancellable<R> {
    fn seek(&mut self, position: std::io::SeekFrom) -> std::io::Result<u64> {
        if self.stop.load(Ordering::Relaxed) {
            return Err(std::io::Error::other("archive seek cancelled"));
        }
        self.reader.seek(position)
    }
}
