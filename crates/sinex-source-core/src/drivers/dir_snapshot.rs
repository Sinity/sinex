//! `DirSnapshot`: a directory of files read as a whole (a notes vault, a
//! Maildir).
//!
//! One sorted walk feeds successive parts, comparing file facts with what was
//! already read. The next walk sees changes behind the current part.
//! New and changed files stream into one unnamed PAX tar material, keeping raw
//! file name bytes, ownership, times, permissions, extended attributes, ACLs
//! and sparse ranges. The manifest indexes the stored member data offsets.
//! One member is one record; sparse records expand before parsing and replay.
//!
//! When a walk completes without reaching the part size, files read before but
//! not seen now are recorded as removed: a member holding a short marker line,
//! so each has its own record location and the parser reads the removal. A
//! source whose records are not identified by their path (a Maildir message
//! by its Message-ID) asks the driver to record the removal at the source
//! instead (`removed_at_source`): the reader remembers where each file was
//! last stored, and the file's reading there gets a newer reading, removed.
//!
//! The admitted cursor confirms cached file facts. Until its final byte commits,
//! a retry offers the same bundle again. Each member records the file's size,
//! change time and content hash, and the reader saves its file facts
//! with the cursor on the cadence of [`super::memory_due`]. A restart takes
//! the facts from that saved memory and the bundles after it, so an unchanged
//! file is not read or stored again and a file removed while Sinex was down is
//! still recorded as removed.
//!
//! Older framed-directory materials are still read by their manifest format,
//! keeping IDs, bytes and offsets. An unchanged older-format file is trusted
//! as current only after a stable observation hashes equal; its facts are
//! saved again with change times through admission, pending until the
//! checkpoint's cursor is acknowledged. Traversal may continue behind an
//! older snapshot to recover removal locations, each part bounded by the
//! cursor or the newer part's `previous_through`. History pages stop at the
//! part holding saved memory unless older locations are still needed.
use super::{Acquired, DriverError, NewMaterial, StoredBytes};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sinex_model::{
    InputRef, MaterialId, ObservationFacts, RecordLocation, RevisionChange, Timestamp,
};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

type EntryFacts = Result<(u64, i128), String>;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FileFacts {
    size: u64,
    hash: [u8; 32],
    modified_ns: Option<i128>,
    changed_ns: Option<i128>,
}

type FileMemory = HashMap<PathBuf, Option<FileFacts>>;

mod format;
mod paths;
mod restore;
pub(crate) use restore::saved_through;
mod tar;
pub use format::Sparse;
pub(crate) use format::{decode as decode_record, is_directory, validate as validate_records};

type Locate = fn(&[u8]) -> Option<&'static str>;

/// Source-owned selection and removal policy, also used to restore prior walks.
#[derive(Clone, Copy)]
pub struct Directory {
    /// Which files to read, by display path relative to the root.
    pub select: fn(&str) -> bool,
    /// Whether a removed file's last reading is recorded as removed at the
    /// source, for parsers that cannot read the removal from its marker.
    pub removed_at_source: bool,
}

impl Directory {
    pub fn at(self, root: PathBuf, host: String) -> DirSnapshot {
        DirSnapshot {
            root,
            host,
            directory: self,
            part_bytes: 64 << 20,
            locate: None,
        }
    }
}

pub struct DirSnapshot {
    pub root: PathBuf,
    pub host: String,
    pub directory: Directory,
    /// Bytes per material; a walk that reaches it continues on the next poll.
    pub part_bytes: usize,
    /// A media type records a file by hash and facts, with no stored file bytes.
    /// The classifier receives at most its first 4,096 bytes.
    pub locate: Option<Locate>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cursor {
    pub material: Option<MaterialId>,
    pub part_index: u32,
    /// Admitted byte end within the current bundle; none before the first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub through: Option<usize>,
    /// The part at whose end the reader last saved its memory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_part: Option<u32>,
    /// Files stored or recorded as removed since that part.
    #[serde(default)]
    pub changed_since_memory: u64,
}

/// What was already read, by relative path: size, change time, content hash.
#[derive(Default)]
pub struct DirState {
    pub(crate) access: crate::input::InputAccess,
    files: FileMemory,
    /// Only the running reader needs a continuation. A restart walks again
    /// against admitted file facts restored from the existing checkpoint.
    scan: Option<Scan>,
    checkpoint_pending: bool,
    saved_memory: bool,
    checkpoint_cursor: Option<Value>,
    locations: HashMap<PathBuf, RecordLocation>,
    /// The newest bundle and the file facts it records once admitted.
    held: Option<HeldSnapshot>,
    failures: HashMap<PathBuf, String>,
    /// Unstable files need a read even if their size and time return to cached values.
    retries: HashSet<PathBuf>,
    /// Paths a restart has already decided from a newer bundle.
    remembered: HashSet<PathBuf>,
    located: HashSet<PathBuf>,
}

struct Scan {
    found: BTreeMap<PathBuf, EntryFacts>,
    next: PathBuf,
    excluded: Vec<PathBuf>,
    failed: Vec<PathBuf>,
    membership_path: String,
}

impl Scan {
    fn new(
        found: BTreeMap<PathBuf, EntryFacts>,
        excluded: Vec<PathBuf>,
        files: &FileMemory,
    ) -> Self {
        let mut membership_path = ".sinex-membership".to_owned();
        while found
            .keys()
            .chain(files.keys())
            .any(|path| path.starts_with(&membership_path))
        {
            membership_path.push('_');
        }
        let failed = found
            .iter()
            .filter(|(_, facts)| facts.is_err())
            .map(|(path, _)| path.clone())
            .collect();
        Self {
            found,
            next: PathBuf::new(),
            excluded,
            failed,
            membership_path,
        }
    }

    fn preserves(&self, path: &Path) -> bool {
        self.found.contains_key(path)
            || self
                .failed
                .iter()
                .chain(&self.excluded)
                .any(|prefix| path.starts_with(prefix))
    }
}

/// Keep unadmitted edits separate without copying every known file on each part.
#[derive(Default)]
struct Changes {
    files: FileMemory,
    locations: HashMap<PathBuf, RecordLocation>,
    gone: HashSet<PathBuf>,
}

impl Changes {
    fn apply(self, state: &mut DirState) {
        for path in self.gone {
            state.files.remove(&path);
            state.locations.remove(&path);
        }
        state.files.extend(self.files);
        state.locations.extend(self.locations);
    }

    fn file_count(&self, state: &DirState) -> usize {
        state.files.len() - self.gone.len()
            + self
                .files
                .keys()
                .filter(|path| !state.files.contains_key(*path))
                .count()
    }

    fn memory(&self, state: &DirState, through: u64) -> Arc<[u8]> {
        restore::memory_of(
            state
                .files
                .iter()
                .filter(|(path, _)| !self.gone.contains(*path) && !self.files.contains_key(*path))
                .chain(&self.files),
            state
                .locations
                .iter()
                .filter(|(path, _)| {
                    !self.gone.contains(*path) && !self.locations.contains_key(*path)
                })
                .chain(&self.locations),
            through,
        )
    }
}

struct HeldSnapshot {
    material: super::held::HeldMaterial,
    changes: Changes,
    failures: HashMap<PathBuf, String>,
    retries: HashSet<PathBuf>,
}

/// The marker a removed file's member holds.
pub fn removed_marker(path: &str) -> Vec<u8> {
    let mut line = json!({"removed": path}).to_string().into_bytes();
    line.push(b'\n');
    line
}

impl DirSnapshot {
    fn input(&self) -> InputRef {
        InputRef {
            kind: "directory".into(),
            locator: paths::display(&self.root),
            host: self.host.clone(),
        }
    }

    pub fn poll(
        &self,
        clock: crate::Clock,
        cursor: &Value,
        state: &mut DirState,
    ) -> Result<Acquired, DriverError> {
        self.poll_excluding(clock, cursor, state, &[])
    }

    pub fn poll_excluding(
        &self,
        clock: crate::Clock,
        cursor: &Value,
        state: &mut DirState,
        excluded: &[PathBuf],
    ) -> Result<Acquired, DriverError> {
        let previous: Cursor = super::decode_cursor(cursor)?;
        state.release_admitted(cursor);
        if let Some(held) = &state.held {
            return held.material.acquired(cursor);
        }
        let facts = match state.access.facts(clock, &self.root) {
            Ok(f) => f,
            Err(e) => {
                return Ok(Acquired::unavailable(
                    clock,
                    self.input(),
                    cursor,
                    format!("{}: {e}", self.root.display()),
                ));
            }
        };
        let boundary = match &state.access {
            crate::input::InputAccess::Local => crate::binding::resolved(&self.root),
            crate::input::InputAccess::Within(_) => self.root.clone(),
        };
        let excluded: Vec<_> = excluded
            .iter()
            .filter_map(|path| {
                path.strip_prefix(&self.root)
                    .or_else(|_| path.strip_prefix(&boundary))
                    .ok()
                    .map(Path::to_owned)
            })
            .collect();
        let scan = state
            .scan
            .take()
            .filter(|scan| scan.excluded == excluded)
            .unwrap_or_else(|| {
                let mut found = BTreeMap::new();
                if !excluded.iter().any(|prefix| prefix.as_os_str().is_empty()) {
                    walk_files(
                        &state.access,
                        &self.root,
                        &self.root,
                        &mut |path| excluded.iter().any(|prefix| path.starts_with(prefix)),
                        &|path| (self.directory.select)(&paths::display(path)),
                        &mut |path, result| {
                            let facts = result
                                .map(|metadata| (metadata.len(), tar::change_time(&metadata)));
                            found.insert(path.to_owned(), facts);
                        },
                    );
                }
                Scan::new(found, excluded, &state.files)
            });
        self.poll_entries(clock, cursor, state, previous, facts, scan)
    }

    fn poll_entries(
        &self,
        clock: crate::Clock,
        cursor: &Value,
        state: &mut DirState,
        previous: Cursor,
        mut facts: ObservationFacts,
        mut scan: Scan,
    ) -> Result<Acquired, DriverError> {
        let now = clock();
        let membership_path = &scan.membership_path;
        let id = MaterialId::new();
        let mut bundle = tar::Archive::new(tempfile::tempfile()?);
        let mut length = 0usize;
        let mut changes = Changes::default();
        let mut removed = Vec::new();
        let mut next_failures = state.failures.clone();
        let mut next_retries = state.retries.clone();
        let mut records = Vec::new();
        let mut members = Vec::new();
        let mut complete = true;
        let mut files_read = false;
        let mut observed_bytes = 0usize;
        for (relative, entry) in scan.found.range(scan.next.clone()..) {
            let display = paths::display(relative);
            let (size, changed) = match entry {
                Ok(facts) => facts,
                Err(reason) => {
                    if next_failures.get(relative) == Some(reason) {
                        continue;
                    }
                    next_failures.insert(relative.clone(), reason.clone());
                    entry_failure(
                        &mut bundle,
                        &mut length,
                        &mut members,
                        &mut records,
                        relative,
                        reason,
                        membership_path,
                    )?;
                    continue;
                }
            };
            if let Some(Some(known)) = state.files.get(relative)
                && known.size == *size
                && known.changed_ns == Some(*changed)
                && !state.failures.contains_key(relative)
                && !state.retries.contains(relative)
            {
                next_failures.remove(relative);
                continue;
            }
            if (files_read || observed_bytes != 0)
                && (size.saturating_add(1)
                    > self
                        .part_bytes
                        .saturating_sub(length.saturating_add(observed_bytes))
                        as u64)
            {
                scan.next = relative.clone();
                complete = false;
                break;
            }
            if let Some(Some(known)) = state.files.get(relative)
                && known.changed_ns.is_none()
                && known.size == *size
                && !state.failures.contains_key(relative)
                && !state.retries.contains(relative)
            {
                observed_bytes =
                    observed_bytes.saturating_add(usize::try_from(*size).unwrap_or(usize::MAX));
                match tar::observe_hash(&state.access, &self.root.join(relative), *size, *changed) {
                    Ok(Some(hash)) if hash == known.hash => {
                        changes.files.insert(
                            relative.clone(),
                            Some(FileFacts {
                                changed_ns: Some(*changed),
                                ..*known
                            }),
                        );
                        state.checkpoint_pending = true;
                        continue;
                    }
                    Ok(None) => {
                        scan.failed.push(relative.clone());
                        next_retries.insert(relative.clone());
                        continue;
                    }
                    // A changed file is captured into the TAR as usual. That path
                    // also records an entry failure if the current read fails.
                    Ok(Some(_)) | Err(_) => {}
                }
            }
            // Source failures leave this file's remembered facts unchanged, so
            // the next poll retries it. Bundle writes still fail the poll.
            let captured = tar::capture(
                &state.access,
                &self.root.join(relative),
                relative,
                &mut bundle,
                *size,
                *changed,
                self.locate,
            )?;
            let captured = match captured {
                Ok(Some(captured)) => captured,
                Ok(None) => {
                    scan.failed.push(relative.clone());
                    next_retries.insert(relative.clone());
                    tar::rewind(&mut bundle, length)?;
                    continue;
                }
                Err(reason) => {
                    scan.failed.push(relative.clone());
                    tar::rewind(&mut bundle, length)?;
                    if state.failures.get(relative) == Some(&reason) {
                        next_failures.insert(relative.clone(), reason);
                        continue;
                    }
                    next_failures.insert(relative.clone(), reason.clone());
                    entry_failure(
                        &mut bundle,
                        &mut length,
                        &mut members,
                        &mut records,
                        relative,
                        &reason,
                        membership_path,
                    )?;
                    continue;
                }
            };
            next_failures.remove(relative);
            next_retries.remove(relative);
            changes.files.insert(
                relative.clone(),
                Some(FileFacts {
                    size: *size,
                    hash: captured.node.content_hash,
                    modified_ns: Some(captured.node.mtime_ns.parse().expect("captured time")),
                    changed_ns: Some(*changed),
                }),
            );
            let offset = captured.offset;
            let end = offset
                .checked_add(captured.length)
                .ok_or_else(|| DriverError::Read("tar exceeds addressable size".into()))?;
            members.push(json!({
                "path": display,
                "stream_offset": offset,
                "length": captured.length,
                "mtime_ns": captured.node.mtime_ns,
                "node": captured.node,
            }));
            if let Some(media_type) = captured.located {
                let member = members.last_mut().expect("member added");
                member["located"] = json!(true);
                member["media_type"] = json!(media_type);
            }
            paths::add_path_bytes(members.last_mut().expect("member added"), relative);
            length = tar::position(&mut bundle)?;
            records.push((offset, end));
            if self.directory.removed_at_source {
                changes.locations.insert(
                    relative.clone(),
                    RecordLocation {
                        material: id,
                        record_offset: offset as u64,
                    },
                );
            }
            files_read = true;
        }
        if complete {
            let mut gone: Vec<PathBuf> = state
                .files
                .keys()
                .filter(|p| !scan.preserves(p))
                .cloned()
                .collect();
            gone.sort();
            for relative in gone {
                changes.gone.insert(relative.clone());
                if let Some(location) = state.locations.get(&relative) {
                    removed.push(*location);
                }
                next_retries.remove(&relative);
                let display = paths::display(&relative);
                let marker = removed_marker(&display);
                let offset = tar::marker(
                    &mut bundle,
                    &format!("{membership_path}/{}", members.len()),
                    &marker,
                )?;
                members.push(json!({
                    "path": display,
                    "stream_offset": offset,
                    "length": marker.len(),
                    "removed_at_ns": now.unix_ns().to_string(),
                }));
                paths::add_path_bytes(members.last_mut().expect("member added"), &relative);
                records.push((offset, offset + marker.len()));
            }
            next_retries.retain(|path| scan.preserves(path));
            next_failures.retain(|path, _| scan.preserves(path));
        }
        if records.is_empty() {
            changes.apply(state);
            state.failures = next_failures;
            state.retries = next_retries;
            facts.changed = false;
            let memory = if state.checkpoint_pending {
                match previous.material {
                    Some(material) => {
                        let through = previous.through.ok_or_else(|| {
                            DriverError::Cursor(
                                "directory checkpoint has no admitted prefix".into(),
                            )
                        })?;
                        Some(sinex_model::ReaderMemory {
                            material,
                            bytes: restore::memory_of(
                                &state.files,
                                &state.locations,
                                through as u64,
                            ),
                        })
                    }
                    None => None,
                }
            } else {
                None
            };
            let next_cursor = if memory.is_some() {
                let checkpoint = serde_json::to_value(Cursor {
                    memory_part: Some(previous.part_index),
                    changed_since_memory: 0,
                    ..previous
                })
                .expect("cursor serializes");
                state.checkpoint_cursor = Some(checkpoint.clone());
                checkpoint
            } else {
                cursor.clone()
            };
            state.scan = (!complete).then_some(scan);
            return Ok(Acquired {
                memory,
                input: self.input(),
                observation: facts,
                revision: RevisionChange::Same,
                material: None,
                cursor_without_material: next_cursor,
            });
        }
        // Every file read by one walk is as new as the walk; the records are
        // listed so a replay finds them in the bundle.
        let mut manifest = json!({
            "path": paths::display(&self.root),
            "host": self.host,
            "media_type": format::MEDIA_TYPE,
            "scan_complete": complete && scan.failed.is_empty(),
            "membership_path": membership_path,
            "members": members,
            "records": records,
            "read_at_ns": i64::try_from(now.unix_ns()).unwrap_or(i64::MAX),
        });
        paths::add_path_bytes(&mut manifest, &self.root);
        let manifest = sinex_model::Manifest::from_json(manifest);
        let part_index = if previous.material.is_some() {
            previous.part_index + 1
        } else {
            0
        };
        let changed = previous
            .changed_since_memory
            .saturating_add(members.len() as u64);
        let due = state.checkpoint_pending
            || super::memory_due(
                part_index,
                previous.memory_part,
                changed,
                changes.file_count(state) as u64,
            );
        let record_end = records.last().expect("records present").1;
        let memory = due.then(|| changes.memory(state, record_end as u64));
        let previous_part = previous.material;
        let cursor_at = move |end: usize| {
            let last = end >= record_end;
            let end = end.min(record_end);
            serde_json::to_value(Cursor {
                material: Some(id),
                part_index,
                through: Some(end),
                memory_part: if last && due {
                    Some(part_index)
                } else {
                    previous.memory_part
                },
                changed_since_memory: if last {
                    if due { 0 } else { changed }
                } else {
                    previous.changed_since_memory
                },
            })
            .expect("cursor serializes")
        };
        if memory.is_some() {
            state.checkpoint_cursor = Some(cursor_at(record_end));
        }
        let acquired = Acquired {
            memory: memory.map(|bytes| sinex_model::ReaderMemory {
                material: id,
                bytes,
            }),
            input: self.input(),
            observation: facts,
            revision: RevisionChange::Snapshot,
            material: Some(NewMaterial {
                id,
                bytes: Vec::new(),
                stored: Some(StoredBytes::FramedFile(Arc::new(bundle.into_inner()?))),
                records,
                part_index,
                previous_part,
                reading_order: super::reading_order(&manifest),
                manifest,
                cursor_at: std::sync::Arc::new(move |end| Ok(cursor_at(end))),
                aligned: false,
                removed,
                owned_files: Vec::new(),
            }),
            cursor_without_material: Value::Null,
        };
        let held = super::held::HeldMaterial::hold(acquired, cursor)?;
        let acquired = held.acquired(cursor)?;
        state.scan = (!complete).then_some(scan);
        state.held = Some(HeldSnapshot {
            material: held,
            changes,
            failures: next_failures,
            retries: next_retries,
        });
        Ok(acquired)
    }
}

fn entry_failure(
    bundle: &mut tar::Archive,
    length: &mut usize,
    members: &mut Vec<Value>,
    records: &mut Vec<(usize, usize)>,
    path: &Path,
    reason: &str,
    membership_path: &str,
) -> Result<(), DriverError> {
    let display = paths::display(path);
    let marker = json!({"path": display, "read_error": reason}).to_string();
    let offset = tar::marker(
        bundle,
        &format!("{membership_path}/{}", members.len()),
        marker.as_bytes(),
    )?;
    *length = tar::position(bundle)?;
    members.push(json!({
        "path": display,
        "stream_offset": offset,
        "length": marker.len(),
        "read_error": reason,
    }));
    paths::add_path_bytes(members.last_mut().expect("member added"), path);
    records.push((offset, offset + marker.len()));
    Ok(())
}

fn metadata_mtime(metadata: &std::fs::Metadata) -> i128 {
    use std::os::unix::fs::MetadataExt;
    i128::from(metadata.mtime()) * 1_000_000_000 + i128::from(metadata.mtime_nsec())
}

fn same_file(before: &std::fs::Metadata, after: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    before.dev() == after.dev()
        && before.ino() == after.ino()
        && before.len() == after.len()
        && before.mtime() == after.mtime()
        && before.mtime_nsec() == after.mtime_nsec()
        && before.ctime() == after.ctime()
        && before.ctime_nsec() == after.ctime_nsec()
}

/// Enumerate native paths relative to `root`, starting at `dir`. Prune
/// entries before inspecting them and select only among regular files.
/// A failed branch or link never proves earlier members were removed.
pub fn walk_files(
    access: &crate::input::InputAccess,
    root: &Path,
    dir: &Path,
    prune: &mut impl FnMut(&Path) -> bool,
    select: &impl Fn(&Path) -> bool,
    visit: &mut impl FnMut(&Path, Result<std::fs::Metadata, String>),
) {
    let branch = dir.strip_prefix(root).expect("within root");
    let entries = match access.entries(dir) {
        Ok(entries) => entries,
        Err(error) => {
            visit(branch, Err(error.to_string()));
            return;
        }
    };
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                visit(branch, Err(error.to_string()));
                continue;
            }
        };
        let path = dir.join(entry.file_name());
        let relative = path.strip_prefix(root).expect("within root");
        if prune(relative) {
            continue;
        }
        let kind = match entry.file_type() {
            Ok(kind) => kind,
            Err(error) => {
                visit(relative, Err(error.to_string()));
                continue;
            }
        };
        if kind.is_dir() {
            walk_files(access, root, &path, prune, select, visit);
        } else if kind.is_symlink() {
            visit(
                relative,
                Err("directory scan does not follow symbolic links".into()),
            );
        } else if kind.is_file() && select(relative) {
            // The name can change between listing the parent and stat.
            let facts = access
                .symlink_metadata(&path)
                .map_err(|error| error.to_string())
                .and_then(|metadata| {
                    if metadata.is_file() {
                        Ok(metadata)
                    } else {
                        Err("directory entry is no longer a regular file".into())
                    }
                });
            visit(relative, facts);
        }
    }
}

#[cfg(test)]
mod tests;
