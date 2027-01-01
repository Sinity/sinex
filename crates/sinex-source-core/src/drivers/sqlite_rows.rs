//! `SqliteRows`: another program's SQLite database (Atuin, ActivityWatch,
//! Chromium, the machine telemetry collector). Each poll reads one consistent
//! snapshot. How much it reads depends on how the provider changes its rows
//! ([`Changes`]):
//!
//! - Rows updated in place (Atuin fills in duration and exit when a command
//!   ends, and sets `deleted_at`): rows after the cursor, plus rows that can
//!   still change. A full pass runs periodically, and on the first poll after
//!   a start, so an update outside the window is still seen.
//! - Rows only appended: rows after the cursor, a page of at most
//!   [`ROWS_PER_PART`] at a time; the next poll reads the next page. Nothing
//!   is remembered per row, so a table of hundreds of millions of rows costs
//!   no memory and a restart reads on from the cursor.
//!
//! The provider's schema is checked on open and a missing column is named.
//!
//! Rows are stored as a JSON-lines material ("rows part"); each line is one
//! row's columns, so the record location is the line's offset and a replay
//! reads exactly the bytes the parser saw. For rows updated in place, rows
//! identical to what this driver already stored are left out of the material.
//! The held material and its row hashes are kept until its final admitted
//! cursor confirms them.
//!
//! For rows updated in place, what the driver already stored survives a
//! restart: the rows still open travel in the cursor, and the row hashes come
//! from the reader memory saved at the end of a recent part
//! ([`RowState::remember_saved`], on the cadence of [`super::memory_due`])
//! plus the stored parts after it ([`RowState::remember_rows`]), so a restart
//! neither reads the whole part sequence nor stores every row again.
//!
//! A row deleted in the provider's database is found by a completed full
//! pass and nowhere else: a row this driver stored and the pass did not
//! return is gone. Its last reading is reported removed at source, located
//! where it was stored, and the material of that pass ends with one line
//! naming the rows the pass found missing (`_full_pass`), after its rows and
//! outside its records. A pass cut short, a read that is not a full pass and
//! an unavailable database infer nothing. Where the provider expires its own
//! rows ([`Changes::InPlaceWithExpiry`]) a missing row is expiry: nothing is
//! recorded and its reading stays.
use super::{Acquired, DriverError, NewMaterial, StoredBytes};
use crate::drain::{RecordBytes, RecordRead};
use rusqlite::{Connection, OpenFlags, types::ValueRef};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sinex_model::json::JsonExt;
use sinex_model::{InputRef, MaterialId, ObservationFacts, RecordLocation, RevisionChange};
use std::borrow::Cow;
use std::collections::HashMap;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;

/// A database file the driver cannot query is unreadable input.
impl From<rusqlite::Error> for DriverError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Read(error.to_string())
    }
}

pub struct SqliteRows {
    pub path: PathBuf,
    pub host: String,
    pub table: Table,
}

/// Stable SQLite input contract. Only the path and host vary across bindings.
#[derive(Clone, Copy, Debug)]
pub struct Table {
    pub name: &'static str,
    /// What to read rows from when the parser needs more than the table (a join
    /// that names a bucket, say), as a parenthesized subquery exposing a column
    /// named `rowid` (the table's row ID). `required` is still checked against
    /// the named base table.
    pub from: Option<&'static str>,
    /// Columns the parser needs; a missing one makes the input unavailable,
    /// named, rather than silently empty.
    pub required: &'static [&'static str],
    pub changes: Changes,
}

impl Table {
    pub fn at(self, path: PathBuf, host: String) -> SqliteRows {
        SqliteRows {
            path,
            host,
            table: self,
        }
    }
}

/// How the provider changes the rows of its table.
#[derive(Clone, Copy, Debug)]
pub enum Changes {
    /// Rows can be updated after they are written.
    InPlace {
        /// Rows that can still change, as a SQL predicate over the table.
        /// `?1` is the start of the mutable window, one day ago, in
        /// nanoseconds since the epoch.
        mutable: &'static str,
        /// How often every row is read and compared, in seconds.
        full_pass_secs: i64,
    },
    /// Rows updated in place by a provider that also expires its own old
    /// rows (a browser's history). A row gone from a full pass was expired:
    /// its reading stays as it is, and it is only forgotten here.
    InPlaceWithExpiry {
        mutable: &'static str,
        full_pass_secs: i64,
    },
    /// Rows are only appended, in rowid order, and never change once
    /// committed (a collector's sample tables).
    Appended,
}

/// The most rows one part of an appended table holds.
pub const ROWS_PER_PART: usize = 50_000;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cursor {
    /// The row namespace: an opaque token minted when the driver first
    /// reads a database file, kept while it reads the same file. A
    /// replacement database starts a new namespace even when its path and
    /// row IDs repeat. Readings key their rows by it, so it must not change
    /// while the file does not.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database_generation: Option<String>,
    /// The file the generation belongs to: its file system's stable identity
    /// and inode ([`DatabaseFile`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database_file: Option<String>,
    pub max_rowid: i64,
    /// The waiting prefix must never be read under a replacement generation.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub following: bool,
    pub last_full_pass_ns: i64,
    /// The highest reading order given out, so every later reading is newer:
    /// a row read again in a later poll, or later in the same poll, replaces
    /// an earlier reading of it.
    #[serde(default)]
    pub last_order: i64,
    pub material: Option<MaterialId>,
    pub part_index: u32,
    /// Rows that were still open (matched the mutable predicate) when last
    /// read; re-read by rowid until they stop changing.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub open: Vec<i64>,
    /// How many bytes of `material` the stored readings cover; a restart
    /// rebuilds the row state from those bytes only.
    #[serde(default)]
    pub through: usize,
    /// The part at whose end the reader last saved its memory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_part: Option<u32>,
    /// Rows stored since that part.
    #[serde(default)]
    pub changed_since_memory: u64,
}

/// A stored row: its ID, the hash of its line and the line's offset in the
/// material that holds it.
type RowHashes = Vec<(i64, [u8; 32], usize)>;

/// What is remembered of a stored row. Kept small: there is one per row of
/// the provider's table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Row {
    hash: [u8; 32],
    /// Where its latest line was stored, which is where its reading is: the
    /// material's place in [`RowState::materials`] and the line's offset.
    /// [`UNLOCATED`] for a row restored from a memory saved without
    /// locations.
    material: u32,
    offset: u64,
    /// The last full pass that returned the row ([`RowState::pass`]).
    seen: u32,
}

/// The `material` of a row whose location is unknown.
const UNLOCATED: u32 = u32::MAX;

/// The newest material, the rows it stores and the rows its full pass found
/// gone: all take effect once the material is admitted.
struct Held {
    material: super::held::HeldMaterial,
    id: MaterialId,
    rows: RowHashes,
    gone: Vec<i64>,
}

/// What this driver already stored: the hash of each row's stored line, by
/// rowid. Kept for the life of the source task and rebuilt on a restart from
/// the saved memory and the parts after it. An empty state (no stored parts
/// yet) triggers a full pass, whose repeats admission suppresses.
#[derive(Debug, Default)]
pub struct RowState {
    pub(crate) access: crate::input::InputAccess,
    pub(crate) export: Option<Arc<DatabaseExport>>,
    hashes: HashMap<i64, Row>,
    /// The materials rows are located in, named by their place here.
    materials: Vec<MaterialId>,
    /// The number of the current or last full pass.
    pass: u32,
    /// Rows a newer part recorded as gone, while a restart restores older
    /// parts: their older lines are not remembered again.
    gone: std::collections::HashSet<i64>,
    /// Whether this process has polled since the state was made: the first
    /// poll after a start is a full pass even when the hashes were rebuilt,
    /// so an update made while Sinex was down is seen.
    polled: bool,
    /// Only a completed poll with no new material can skip another private
    /// copy at this cursor. Restart and full comparisons always read again.
    unchanged: Option<(Value, Vec<Option<FileState>>)>,
    /// The newest material and what it changes once admitted.
    held: Option<Held>,
}

impl std::fmt::Debug for Held {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Held")
            .field("material", &self.material)
            .field("rows", &self.rows.len())
            .field("gone", &self.gone)
            .finish()
    }
}

impl RowState {
    /// Once `cursor` admits the held material, keep its row hashes and drop
    /// its bytes.
    pub fn release_admitted(&mut self, cursor: &Value) {
        if let Some(held) = &self.held
            && held.material.admitted(cursor)
        {
            let held = self.held.take().expect("checked");
            for rowid in held.gone {
                self.hashes.remove(&rowid);
            }
            let material = self.material(held.id);
            let seen = self.pass;
            self.hashes
                .extend(held.rows.into_iter().map(|(rowid, hash, offset)| {
                    (
                        rowid,
                        Row {
                            hash,
                            material,
                            offset: offset as u64,
                            seen,
                        },
                    )
                }));
            self.polled = true;
        }
    }

    /// The place of `id` in the materials rows are located in.
    fn material(&mut self, id: MaterialId) -> u32 {
        if self.materials.last() != Some(&id) {
            self.materials.push(id);
        }
        u32::try_from(self.materials.len() - 1).expect("fewer than four billion parts")
    }

    /// Where a remembered row's reading is, when known.
    fn location(&self, row: &Row) -> Option<RecordLocation> {
        (row.material != UNLOCATED).then(|| RecordLocation {
            material: self.materials[row.material as usize],
            record_offset: row.offset,
        })
    }

    /// Remember the rows of one stored part, `material`. Parts are offered
    /// newest first, so a row already remembered keeps its newer line, and a
    /// row a newer part found gone stays forgotten.
    pub fn remember_rows(&mut self, material: MaterialId, bytes: &[u8]) {
        let material = self.material(material);
        let mut offset = 0;
        let mut gone_here = Vec::new();
        for line in bytes.split_inclusive(|b| *b == b'\n') {
            let at = offset;
            offset += line.len();
            let line = line.strip_suffix(b"\n").unwrap_or(line);
            let Ok(row) = serde_json::from_slice::<Map<String, Value>>(line) else {
                continue;
            };
            if row.contains_key(FULL_PASS) {
                if let Ok(pass) = FullPass::deserialize(Value::Object(row)) {
                    gone_here.extend(pass.result.missing_rowids.into_owned());
                }
            } else if let Some(rowid) = row.i64("_rowid")
                && !self.gone.contains(&rowid)
            {
                self.hashes.entry(rowid).or_insert(Row {
                    hash: *blake3::hash(line).as_bytes(),
                    material,
                    offset: at as u64,
                    seen: 0,
                });
            }
        }
        // A row a newer part stored again came back after this pass found
        // it gone: it stays remembered.
        for rowid in gone_here {
            if !self.hashes.contains_key(&rowid) {
                self.gone.insert(rowid);
            }
        }
    }

    /// Every stored part and the saved memory have been offered.
    pub fn restored(&mut self) {
        self.gone = Default::default();
    }

    pub fn is_empty(&self) -> bool {
        self.hashes.is_empty()
    }

    /// Remember the rows of a saved memory that no newer part decided.
    pub fn remember_saved(&mut self, memory: &[u8]) -> Result<(), DriverError> {
        let damaged = || DriverError::Cursor("saved row memory is damaged".into());
        if let Some(located) = memory.strip_prefix(MEMORY_WITH_LOCATIONS) {
            let (entries, rest) = located.as_chunks::<LOCATED_ENTRY>();
            if !rest.is_empty() {
                return Err(damaged());
            }
            // Many rows share a material: each material is placed once.
            let mut places: HashMap<uuid::Uuid, u32> = HashMap::new();
            for entry in entries {
                let rowid = i64::from_le_bytes(entry[..8].try_into().expect("eight bytes"));
                if self.gone.contains(&rowid) || self.hashes.contains_key(&rowid) {
                    continue;
                }
                let material = uuid::Uuid::from_bytes(entry[40..56].try_into().expect("16 bytes"));
                let material = if material.is_nil() {
                    UNLOCATED
                } else {
                    *places.entry(material).or_insert_with(|| {
                        self.materials.push(MaterialId(material));
                        u32::try_from(self.materials.len() - 1)
                            .expect("fewer than four billion parts")
                    })
                };
                self.hashes.insert(
                    rowid,
                    Row {
                        hash: entry[8..40].try_into().expect("32 bytes"),
                        material,
                        offset: u64::from_le_bytes(entry[56..].try_into().expect("eight bytes")),
                        seen: 0,
                    },
                );
            }
            return Ok(());
        }
        // A memory saved before locations were kept: IDs and hashes only.
        let (entries, rest) = memory.as_chunks::<MEMORY_ENTRY>();
        if !rest.is_empty() {
            return Err(damaged());
        }
        for entry in entries {
            let (rowid, hash) = entry.split_at(8);
            let rowid = i64::from_le_bytes(rowid.try_into().expect("eight bytes"));
            if !self.gone.contains(&rowid) {
                self.hashes.entry(rowid).or_insert(Row {
                    hash: hash.try_into().expect("32 bytes"),
                    material: UNLOCATED,
                    offset: 0,
                    seen: 0,
                });
            }
        }
        Ok(())
    }

    /// The memory to save once the part `material` is admitted, with the
    /// rows it stores (`newer`) and without the rows its pass found `gone`:
    /// after [`MEMORY_WITH_LOCATIONS`], each row's ID (eight bytes
    /// little-endian), line hash, material and offset, in row order. A row
    /// whose location is unknown has the nil material.
    fn memory_with(&self, material: MaterialId, newer: &RowHashes, gone: &[i64]) -> Arc<[u8]> {
        let mut rows: std::collections::BTreeMap<i64, ([u8; 32], Option<RecordLocation>)> = self
            .hashes
            .iter()
            .map(|(rowid, row)| (*rowid, (row.hash, self.location(row))))
            .collect();
        for rowid in gone {
            rows.remove(rowid);
        }
        rows.extend(newer.iter().map(|(rowid, hash, offset)| {
            (
                *rowid,
                (
                    *hash,
                    Some(RecordLocation {
                        material,
                        record_offset: *offset as u64,
                    }),
                ),
            )
        }));
        let mut bytes =
            Vec::with_capacity(MEMORY_WITH_LOCATIONS.len() + rows.len() * LOCATED_ENTRY);
        bytes.extend_from_slice(MEMORY_WITH_LOCATIONS);
        for (rowid, (hash, at)) in rows {
            bytes.extend_from_slice(&rowid.to_le_bytes());
            bytes.extend_from_slice(&hash);
            let (material, offset) = at.map_or((uuid::Uuid::nil(), 0), |at| {
                (at.material.0, at.record_offset)
            });
            bytes.extend_from_slice(material.as_bytes());
            bytes.extend_from_slice(&offset.to_le_bytes());
        }
        bytes.into()
    }
}

/// One remembered row in a memory saved without locations: its ID and line
/// hash.
const MEMORY_ENTRY: usize = 8 + 32;
/// What a saved memory with locations begins with. No memory saved without
/// them starts so: its first eight bytes are a row ID.
const MEMORY_WITH_LOCATIONS: &[u8] = b"sinex rows with locations\0";
/// One remembered row with its location: ID, line hash, material, offset.
const LOCATED_ENTRY: usize = 8 + 32 + 16 + 8;
/// The key of the line a full pass that found rows gone ends its material
/// with.
const FULL_PASS: &str = "_full_pass";

#[derive(Deserialize, Serialize)]
struct FullPass<'a> {
    #[serde(rename = "_full_pass")]
    result: PassResult<'a>,
}

#[derive(Deserialize, Serialize)]
struct PassResult<'a> {
    #[serde(skip_deserializing, skip_serializing_if = "Option::is_none")]
    rows: Option<u64>,
    missing_rowids: Cow<'a, [i64]>,
}

/// The withdrawals in the part's closing full-pass record. A partial part
/// has no accepted close. As with ordinary records, replay refuses a
/// malformed claimed close instead of inferring absence from unreadable bytes.
pub fn recorded_removals(
    manifest: &sinex_model::Manifest,
    body: &dyn RecordRead,
    admitted: Option<u64>,
) -> Result<Vec<i64>, DriverError> {
    let Some(records) = manifest.records.as_deref() else {
        return Ok(Vec::new());
    };
    let start = records.last().map_or(0, |&(_, end)| end);
    let end = body.length();
    if start as u64 == end || admitted.is_some_and(|through| through < end) {
        return Ok(Vec::new());
    }
    let end = usize::try_from(end).map_err(|e| {
        DriverError::Read(format!("SQLite rows part exceeds addressable size: {e}"))
    })?;
    let bytes = RecordBytes::Reader(body);
    let reader = bytes.reader(start, end)?;
    let pass: FullPass<'_> = serde_json::from_reader(std::io::BufReader::new(reader))
        .map_err(|error| DriverError::Read(format!("invalid SQLite full-pass record: {error}")))?;
    Ok(pass.result.missing_rowids.into_owned())
}

/// Whether a stored rows part ends with a full-pass line naming removed
/// rows: bytes after its last record. Read from stored facts, without the
/// bytes.
pub fn records_removals(manifest: &sinex_model::Manifest, length: u64) -> bool {
    generation(manifest).is_some()
        && manifest
            .records
            .as_deref()
            .is_some_and(|records| records.last().map_or(0, |&(_, end)| end as u64) < length)
}

/// The row namespace a rows part was read in ([`Cursor::database_generation`]).
/// Row IDs, and so removals, mean something only within one generation.
pub fn generation(manifest: &sinex_model::Manifest) -> Option<&str> {
    manifest.detail("database_generation").as_str()
}

/// The removals a replay of one rows-part sequence issues again. Each record
/// that offered readings in the replay is remembered by the rowid framed in
/// its line; a later part's full pass that found the row gone withdraws the
/// remembered reading. A row that failed interpretation, or whose readings
/// fall outside the replay's scope, offered nothing and is not withdrawn.
#[derive(Default)]
pub struct ReplayRemovals(HashMap<i64, Vec<RecordLocation>>);

impl ReplayRemovals {
    /// `record` is the framed line at `location` that offered readings.
    pub fn offered(&mut self, location: RecordLocation, record: &[u8]) -> Result<(), DriverError> {
        #[derive(Deserialize)]
        struct Framed {
            #[serde(rename = "_rowid")]
            rowid: i64,
        }
        let framed: Framed = serde_json::from_slice(record)
            .map_err(|e| DriverError::Read(format!("rows part record has no rowid: {e}")))?;
        // A confirmation keeps the live event at its first location. Only
        // admission knows which of these offers actually replaced the head.
        self.0.entry(framed.rowid).or_default().push(location);
        Ok(())
    }

    /// The offered readings the part's closing full pass found gone.
    pub fn withdraw(
        &mut self,
        manifest: &sinex_model::Manifest,
        body: &dyn RecordRead,
        admitted: Option<u64>,
    ) -> Result<Vec<RecordLocation>, DriverError> {
        Ok(recorded_removals(manifest, body, admitted)?
            .into_iter()
            .filter_map(|row| self.0.remove(&row))
            .flatten()
            .collect())
    }
}

/// A database file's identity on its host: its file system's stable
/// identity and its inode. It survives remounts and reboots, which the
/// device number does not on btrfs; `VACUUM` and in-place writes keep it,
/// and replacing the file changes it.
struct DatabaseFile {
    file_system: u64,
    inode: u64,
}

impl DatabaseFile {
    fn of(facts: &ObservationFacts) -> Self {
        Self {
            file_system: facts.device.expect("file system"),
            inode: facts.inode.expect("file inode"),
        }
    }

    /// Whether `cursor` was reading this file, so its generation continues.
    /// A generation written before the file was recorded was named
    /// `host:device:inode` by a per-mount device number; it continues when
    /// the inode matches, which keeps the readings keyed by it.
    fn continues(&self, cursor: &Cursor) -> bool {
        let Some(generation) = &cursor.database_generation else {
            return false;
        };
        match &cursor.database_file {
            Some(file) => *file == self.to_string(),
            None => generation
                .rsplit(':')
                .next()
                .is_some_and(|inode| inode == self.inode.to_string()),
        }
    }
}

impl std::fmt::Display for DatabaseFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:x}:{}", self.file_system, self.inode)
    }
}

impl SqliteRows {
    fn input(&self) -> InputRef {
        InputRef {
            kind: "sqlite".into(),
            locator: self.path.display().to_string(),
            host: self.host.clone(),
        }
    }

    fn invalid_schema(&self, connection: &Connection) -> Result<Option<String>, DriverError> {
        let columns: Vec<String> = {
            let mut stmt = connection.prepare(&format!(
                "SELECT name FROM pragma_table_info('{}')",
                self.table.name
            ))?;
            stmt.query_map([], |r| r.get::<_, String>(0))
                .and_then(|rows| rows.collect::<Result<_, _>>())?
        };
        if let Some(missing) = self
            .table
            .required
            .iter()
            .find(|c| !columns.iter().any(|have| have == *c))
        {
            return Ok(Some(format!(
                "table {} has no column {missing}",
                self.table.name
            )));
        }
        Ok(None)
    }

    fn finish_read(
        &self,
        connection: Connection,
        input: &DatabaseInput,
        private_index: Option<&LogFacts>,
        access: &crate::input::InputAccess,
        facts: &ObservationFacts,
    ) -> Result<(), String> {
        connection
            .execute_batch("COMMIT")
            .map_err(|error| format!("cannot finish database snapshot: {error}"))?;
        drop(connection);
        if let Some(before) = private_index {
            let after = LogFacts::of(&input.path)
                .map_err(|error| format!("cannot verify database log: {error}"))?;
            if &after != before {
                return Err("provider changed the log during a private-index read".into());
            }
        }
        match access.revision(&self.path) {
            Ok(after) if after.device == facts.device && after.inode == facts.inode => Ok(()),
            _ => Err("database generation changed during the read".into()),
        }
    }

    /// Take the cut on the same committed SQLite snapshot used for reading.
    /// No row contents or derived records belong to the waiting history.
    pub(crate) fn follow_from(
        &self,
        access: &crate::input::InputAccess,
    ) -> Result<Option<Value>, DriverError> {
        if !matches!(self.table.changes, Changes::Appended) {
            return Ok(None);
        }
        let facts = access.revision(&self.path)?;
        let input = DatabaseInput::open(&self.path, access)?;
        let (connection, private_index) = open_for_read(&input.path).map_err(DriverError::Read)?;
        if let Some(reason) = self.invalid_schema(&connection)? {
            return Err(DriverError::Read(reason));
        }
        let max_rowid = connection
            .query_row(
                &format!("SELECT max(rowid) FROM {}", self.table.name),
                [],
                |row| row.get::<_, Option<i64>>(0),
            )?
            .unwrap_or_default();
        self.finish_read(connection, &input, private_index.as_ref(), access, &facts)
            .map_err(DriverError::Read)?;
        let cursor = Cursor {
            database_generation: Some(format!("{}:{}", self.host, uuid::Uuid::now_v7())),
            database_file: Some(DatabaseFile::of(&facts).to_string()),
            max_rowid,
            following: true,
            ..Default::default()
        };
        Ok(Some(
            serde_json::to_value(cursor).expect("cursor serializes"),
        ))
    }

    pub fn poll(
        &self,
        clock: crate::Clock,
        cursor: &Value,
        state: &mut RowState,
    ) -> Result<Acquired, DriverError> {
        let mut previous: Cursor = super::decode_cursor(cursor)?;
        state.release_admitted(cursor);
        if let Some(held) = &state.held {
            return held.material.acquired(cursor);
        }
        let unavailable =
            |reason: String| Acquired::unavailable(clock, self.input(), cursor, reason);
        let facts = match &state.export {
            Some(export) => export.observation.clone(),
            None => match state.access.facts(clock, &self.path) {
                Ok(f) => f,
                Err(e) => return Ok(unavailable(format!("{}: {e}", self.path.display()))),
            },
        };
        let file = DatabaseFile::of(&facts);
        if !file.continues(&previous) {
            if previous.following {
                return Ok(unavailable(
                    "database generation changed while history waits".into(),
                ));
            }
            state.hashes.clear();
            state.polled = false;
            previous = Cursor {
                database_generation: Some(format!("{}:{}", self.host, uuid::Uuid::now_v7())),
                last_order: previous.last_order,
                ..Cursor::default()
            };
        }
        previous.database_file = Some(file.to_string());
        let generation = previous
            .database_generation
            .clone()
            .expect("a continued cursor has a generation");
        let now = clock();
        let now_ns = i64::try_from(now.unix_ns()).unwrap_or(i64::MAX);
        let (mutable, full) = match self.table.changes {
            Changes::InPlace {
                mutable,
                full_pass_secs,
            }
            | Changes::InPlaceWithExpiry {
                mutable,
                full_pass_secs,
            } => (
                Some(mutable),
                !state.polled
                    || now_ns.saturating_sub(previous.last_full_pass_ns)
                        >= full_pass_secs.saturating_mul(1_000_000_000),
            ),
            Changes::Appended => (None, false),
        };

        let cached = state.unchanged.take();
        let same_cursor = cached
            .as_ref()
            .filter(|(saved, _)| !full && saved == cursor);
        let opened = match &state.export {
            Some(export) => Ok(Some(DatabaseInput {
                path: export.image.path.clone(),
                _private: None,
                files: None,
            })),
            None => DatabaseInput::open_changed(
                &self.path,
                &state.access,
                same_cursor.map(|(_, files)| files.as_slice()),
            ),
        };
        let input_database = match opened {
            Ok(Some(input)) => input,
            Ok(None) => {
                state.unchanged = cached;
                return Ok(Acquired::without_material(
                    self.input(),
                    ObservationFacts {
                        changed: false,
                        ..facts
                    },
                    cursor.clone(),
                ));
            }
            Err(error) => return Ok(unavailable(format!("{}: {error}", self.path.display()))),
        };
        let (connection, private_index) = match open_for_read(&input_database.path) {
            Ok(opened) => opened,
            Err(e) => return Ok(unavailable(e)),
        };
        if let Some(reason) = self.invalid_schema(&connection)? {
            return Ok(unavailable(reason));
        }
        let mut open: std::collections::BTreeSet<i64> = previous.open.iter().copied().collect();
        let reopen = if open.is_empty() {
            String::new()
        } else {
            let ids: Vec<String> = open.iter().map(i64::to_string).collect();
            format!(" OR rowid IN ({})", ids.join(","))
        };
        let filter = match (full, mutable) {
            (true, _) => "1".to_string(),
            (false, Some(m)) => format!("rowid > ?2 OR ({m}){reopen}"),
            (false, None) => "rowid > ?2".to_string(),
        };
        let open_column = mutable.map_or("0".to_string(), |m| format!("({m})"));
        let page = match self.table.changes {
            Changes::InPlace { .. } | Changes::InPlaceWithExpiry { .. } => String::new(),
            Changes::Appended => format!(" LIMIT {ROWS_PER_PART}"),
        };
        // Both parameters are always bound; this keeps every variant of the
        // statement at the same parameter count.
        let sql = format!(
            "SELECT {open_column} AS _open, rowid AS _rowid, * FROM {} WHERE ({filter}) AND ?1 IS NOT NULL AND ?2 IS NOT NULL ORDER BY rowid{page}",
            self.table.from.unwrap_or(self.table.name)
        );
        let mut stmt = connection.prepare(&sql)?;
        let names: Vec<String> = stmt.column_names().iter().map(|s| s.to_string()).collect();
        let mut staged = tempfile::tempfile()?;
        let mut length = 0usize;
        let mut hashes = Vec::new();
        let mut records = Vec::new();
        let mut ends: Vec<(usize, i64)> = Vec::new();
        let mut max_rowid = previous.max_rowid;
        // How many rows a full pass returns.
        let mut returned = 0u64;
        if full {
            // The pass numbers itself and marks every stored row it returns.
            state.pass = state.pass.wrapping_add(1).max(1);
            // After a full pass the open rows are those it found open.
            open.clear();
        }
        {
            let mut rows = stmt.query(rusqlite::params![
                now_ns - 86_400_000_000_000,
                previous.max_rowid
            ])?;
            while let Some(row) = rows.next()? {
                let mut object = Map::new();
                let is_open: i64 = row.get(0).unwrap_or(0);
                let rowid: i64 = row.get(1)?;
                for (i, name) in names.iter().enumerate().skip(1) {
                    let value = match row.get_ref(i)? {
                        ValueRef::Null => Value::Null,
                        ValueRef::Integer(n) => json!(n),
                        ValueRef::Real(f) if f.is_finite() => json!(f),
                        // JSON has no infinity (SQLite stores no NaN).
                        ValueRef::Real(f) => {
                            json!({"real": if f > 0.0 { "inf" } else { "-inf" }})
                        }
                        ValueRef::Text(t) => match std::str::from_utf8(t) {
                            Ok(s) => json!(s),
                            Err(_) => json!({"invalid_utf8_hex": hex(t)}),
                        },
                        ValueRef::Blob(b) => json!({"blob_hex": hex(b)}),
                    };
                    object.insert(name.clone(), value);
                }
                max_rowid = max_rowid.max(rowid);
                if full {
                    returned += 1;
                    if let Some(row) = state.hashes.get_mut(&rowid) {
                        row.seen = state.pass;
                    }
                }
                if is_open != 0 {
                    open.insert(rowid);
                } else {
                    open.remove(&rowid);
                }
                let line = Value::Object(object).to_string();
                if mutable.is_some() {
                    let hash = *blake3::hash(line.as_bytes()).as_bytes();
                    if state.hashes.get(&rowid).map(|row| &row.hash) == Some(&hash) {
                        continue;
                    }
                    hashes.push((rowid, hash, length));
                }
                let start = length;
                staged
                    .write_all(line.as_bytes())
                    .and_then(|_| staged.write_all(b"\n"))?;
                length = length.checked_add(line.len() + 1).ok_or_else(|| {
                    DriverError::Read("row material exceeds addressable size".into())
                })?;
                records.push((start, length));
                ends.push((length, rowid));
            }
        }
        drop(stmt);
        if let Err(reason) = self.finish_read(
            connection,
            &input_database,
            private_index.as_ref(),
            &state.access,
            &facts,
        ) {
            return Ok(unavailable(reason));
        }

        let last_full = if full {
            now_ns
        } else {
            previous.last_full_pass_ns
        };
        // The pass completed on one committed view of an unchanged file:
        // a stored row it did not return was deleted.
        let mut gone: Vec<i64> = if full {
            state
                .hashes
                .iter()
                .filter(|(_, row)| row.seen != state.pass)
                .map(|(rowid, _)| *rowid)
                .collect()
        } else {
            Vec::new()
        };
        gone.sort_unstable();
        if matches!(self.table.changes, Changes::InPlaceWithExpiry { .. }) {
            // Expired by the provider: nothing is recorded, and the rows are
            // no longer compared.
            for rowid in gone.drain(..) {
                state.hashes.remove(&rowid);
            }
        }
        let removed: Vec<RecordLocation> = gone
            .iter()
            .filter_map(|rowid| state.location(&state.hashes[rowid]))
            .collect();
        if !gone.is_empty() {
            let line = serde_json::to_value(FullPass {
                result: PassResult {
                    rows: Some(returned),
                    missing_rowids: Cow::Borrowed(&gone),
                },
            })
            .expect("full pass serializes")
            .to_string();
            staged
                .write_all(line.as_bytes())
                .and_then(|_| staged.write_all(b"\n"))?;
            length = length
                .checked_add(line.len() + 1)
                .ok_or_else(|| DriverError::Read("row material exceeds addressable size".into()))?;
        }
        let open: Vec<i64> = open.into_iter().collect();
        if records.is_empty() && gone.is_empty() {
            state.polled = true;
            let unchanged = Cursor {
                max_rowid,
                last_full_pass_ns: last_full,
                open,
                ..previous
            };
            let cursor = serde_json::to_value(unchanged).expect("cursor serializes");
            state.unchanged = input_database.files.map(|files| (cursor.clone(), files));
            return Ok(Acquired::without_material(
                self.input(),
                ObservationFacts {
                    changed: false,
                    ..facts
                },
                cursor,
            ));
        }
        let id = MaterialId::new();
        // Orders are the snapshot's time plus the row's position in it, and
        // never below what earlier polls gave out, so a row read again later
        // (in this poll or a later one) is always newer.
        let base = now_ns.max(previous.last_order.saturating_add(1));
        let mut described = json!({"role": "records", "path": self.path.display().to_string(), "host": self.host, "table": self.table.name, "from": self.table.from, "media_type": "application/x-ndjson", "full_pass": full, "read_at_ns": now_ns, "order_base": base, "read_from": "database", "database_generation": generation});
        if let Some(export) = &state.export {
            described["acquisition_material"] = json!(export.material);
        }
        if private_index.is_some() {
            described["wal_index"] = json!("private");
        }
        let mut manifest = sinex_model::Manifest::from_json(described);
        if !gone.is_empty() {
            // The pass's closing line is evidence, not a row: the records
            // are listed so a replay frames exactly them.
            manifest.records = Some(records.clone());
        }
        let part_index = if previous.material.is_some() {
            previous.part_index + 1
        } else {
            0
        };
        let changed = previous
            .changed_since_memory
            .saturating_add(hashes.len() as u64);
        let added = hashes
            .iter()
            .filter(|(rowid, _, _)| !state.hashes.contains_key(rowid))
            .count();
        // An appended table's reader remembers nothing but its cursor.
        let due = mutable.is_some()
            && super::memory_due(
                part_index,
                previous.memory_part,
                changed,
                (state.hashes.len() + added) as u64,
            );
        let memory = due.then(|| state.memory_with(id, &hashes, &gone));
        let scanned = Cursor {
            following: previous.following,
            database_generation: Some(generation),
            database_file: previous.database_file.clone(),
            max_rowid,
            last_full_pass_ns: last_full,
            last_order: base.saturating_add(length as i64),
            material: Some(id),
            part_index,
            open,
            through: length,
            memory_part: if due {
                Some(part_index)
            } else {
                previous.memory_part
            },
            changed_since_memory: if due { 0 } else { changed },
        };
        let previous_part = previous.material;
        let cursor_at = move |end: usize| {
            let upto = ends
                .iter()
                .take_while(|(e, _)| *e <= end)
                .map(|(_, r)| *r)
                .max()
                .unwrap_or(previous.max_rowid);
            let last = end == length;
            serde_json::to_value(Cursor {
                max_rowid: upto.max(previous.max_rowid),
                last_full_pass_ns: if last {
                    scanned.last_full_pass_ns
                } else {
                    previous.last_full_pass_ns
                },
                last_order: base.saturating_add(end as i64),
                open: if last {
                    scanned.open.clone()
                } else {
                    previous.open.clone()
                },
                through: end,
                memory_part: if last {
                    scanned.memory_part
                } else {
                    previous.memory_part
                },
                changed_since_memory: if last {
                    scanned.changed_since_memory
                } else {
                    previous.changed_since_memory
                },
                ..scanned.clone()
            })
            .expect("cursor serializes")
        };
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
                stored: Some(StoredBytes::FramedFile(Arc::new(staged))),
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
        let material = super::held::HeldMaterial::hold(acquired, cursor)?;
        let acquired = material.acquired(cursor)?;
        state.held = Some(Held {
            material,
            id,
            rows: hashes,
            gone,
        });
        Ok(acquired)
    }
}

/// SQLite owns the committed view, including WAL and rollback-journal rules.
/// A locked database is unavailable: a stable main file may contain spilled
/// uncommitted pages, so copying it cannot replace a read transaction.
///
/// A WAL database whose provider is closed may have a `-wal` with committed
/// frames and no `-shm` wal-index, in a directory the daemon must not write.
/// The shared index cannot be created there, so the read falls back to a
/// private one ([`open_with_private_index`]) and returns the log's facts as
/// they were before it; the caller compares them after the read.
fn open_for_read(path: &std::path::Path) -> Result<(Connection, Option<LogFacts>), String> {
    match open_shared(path) {
        Ok(c) => Ok((c, None)),
        Err(e)
            if e.sqlite_error_code() == Some(rusqlite::ErrorCode::CannotOpen)
                && LogFacts::needs_private_index(path) =>
        {
            let before =
                LogFacts::of(path).map_err(|e| format!("cannot read the log's file facts: {e}"))?;
            let c = open_with_private_index(path)?;
            Ok((c, Some(before)))
        }
        Err(e) => Err(describe_open(e)),
    }
}

/// The normal read: SQLite's shared wal-index beside the database.
fn open_shared(path: &std::path::Path) -> rusqlite::Result<Connection> {
    let c = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    c.busy_timeout(std::time::Duration::from_secs(2))?;
    begin_read(&c)?;
    Ok(c)
}

fn begin_read(c: &Connection) -> rusqlite::Result<()> {
    c.execute_batch("BEGIN")?;
    // Establish the snapshot before inspecting its schema and rows.
    c.query_row("SELECT count(*) FROM sqlite_master", [], |_| Ok(()))
}

fn describe_open(e: rusqlite::Error) -> String {
    format!("cannot open a committed read-only snapshot: {e}")
}

/// A read with SQLite's own heap wal-index: the `unix-none` VFS with
/// `locking_mode=EXCLUSIVE` keeps the index in this connection's memory, so
/// no `-shm` is created, and SQLite's WAL recovery builds it from the
/// committed frames only. The connection is read-only and checkpoints
/// nothing on close, so nothing is written.
///
/// Such an index does not coordinate with a writer, so it is used only when
/// no provider has the database open (a running provider keeps a `-shm`),
/// and a writer that starts during the read is detected by [`LogFacts`].
fn open_with_private_index(path: &std::path::Path) -> Result<Connection, String> {
    let c = Connection::open_with_flags_and_vfs(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        "unix-none",
    )
    .map_err(describe_open)?;
    // Its locks are no-ops, so the close-time checkpoint would not be
    // refused by a lock; the `-wal` may be writable to the daemon (its ACL
    // lets a shared index be used), so the checkpoint is switched off.
    c.set_db_config(
        rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
        true,
    )
    .map_err(describe_open)?;
    c.execute_batch("PRAGMA locking_mode=EXCLUSIVE")
        .map_err(describe_open)?;
    begin_read(&c).map_err(describe_open)?;
    Ok(c)
}

/// The facts of a database file and its `-wal` that any writer changes:
/// identity, size, times and the WAL header's salt, and whether a `-shm`
/// exists. Equal facts before and after a private-index read mean no
/// provider wrote or reset the log while it was read.
#[derive(Debug, PartialEq, Eq)]
struct LogFacts {
    files: [Option<FileState>; 2],
    wal_salt: Option<[u8; 8]>,
    shm: bool,
}

#[derive(Debug, PartialEq, Eq)]
struct FileState {
    device: u64,
    inode: u64,
    length: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}

impl FileState {
    fn of(m: &std::fs::Metadata) -> Self {
        use std::os::unix::fs::MetadataExt;
        Self {
            device: m.dev(),
            inode: m.ino(),
            length: m.len(),
            modified: (m.mtime(), m.mtime_nsec()),
            changed: (m.ctime(), m.ctime_nsec()),
        }
    }
}

/// SQLite opens sibling files itself. For a confined read give it only a
/// private copy of a stable database and its WAL, never the supplied name.
/// The shared index is transient. SQLite rebuilds it from committed frames.
#[derive(Debug)]
pub struct DatabaseInput {
    pub path: PathBuf,
    _private: Option<tempfile::TempDir>,
    files: Option<Vec<Option<FileState>>>,
}

/// One verified, standalone SQLite image shared by all readers of a stage.
#[derive(Debug)]
pub struct DatabaseExport {
    pub material: MaterialId,
    pub image: DatabaseInput,
    pub observation: ObservationFacts,
}

impl DatabaseInput {
    /// Keep a private copy even for a local operator. A WAL with data makes
    /// the main file alone insufficient evidence of the committed rows.
    pub fn export(
        path: &std::path::Path,
        access: &crate::input::InputAccess,
    ) -> std::io::Result<Self> {
        let copy = Self::copy_changed(path, access, None)?.expect("no previous copy");
        if copy.files.as_ref().expect("private copy")[1]
            .as_ref()
            .is_some_and(|wal| wal.length != 0)
        {
            return Err(std::io::Error::other(
                "SQLite export has a write-ahead log; supply a standalone export",
            ));
        }
        Ok(copy)
    }

    pub fn open(
        path: &std::path::Path,
        access: &crate::input::InputAccess,
    ) -> std::io::Result<Self> {
        Ok(Self::open_changed(path, access, None)?.expect("no previous copy"))
    }

    fn open_changed(
        path: &std::path::Path,
        access: &crate::input::InputAccess,
        previous: Option<&[Option<FileState>]>,
    ) -> std::io::Result<Option<Self>> {
        if matches!(access, crate::input::InputAccess::Local) {
            return Ok(Some(Self {
                path: path.into(),
                _private: None,
                files: None,
            }));
        }
        Self::copy_changed(path, access, previous)
    }

    fn copy_changed(
        path: &std::path::Path,
        access: &crate::input::InputAccess,
        previous: Option<&[Option<FileState>]>,
    ) -> std::io::Result<Option<Self>> {
        use std::io::{self, Read};
        let sidecar = |suffix: &str| LogFacts::sibling(path, suffix);
        let names = [path.to_owned(), sidecar("-wal"), sidecar("-journal")];
        let facts = || {
            names
                .iter()
                .map(|name| match access.metadata(name) {
                    Ok(m) => Ok(Some(FileState::of(&m))),
                    Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
                    Err(e) => Err(e),
                })
                .collect::<io::Result<Vec<_>>>()
        };
        let before = facts()?;
        let changed =
            || io::Error::other("database changed during capture; retry a stable revision");
        if before[0].is_none() {
            return Err(io::ErrorKind::NotFound.into());
        }
        // An active rollback journal requires the provider's transaction
        // locks. Never expose dirty database pages as a committed snapshot.
        // PERSIST leaves the journal allocated with the magic invalidated.
        // Require the whole magic field cleared, not a possibly torn prefix.
        if before[2]
            .as_ref()
            .is_some_and(|journal| journal.length != 0)
        {
            let mut magic = [0u8; 8];
            access.open(&names[2])?.read_exact(&mut magic)?;
            if magic != [0; 8] {
                return Err(io::Error::other(
                    "database has an active rollback journal; retry after recovery",
                ));
            }
        }
        if previous == Some(before.as_slice()) {
            return Ok(None);
        }
        let private = tempfile::tempdir()?;
        let target = private.path().join("input");
        for (index, destination) in [target.clone(), LogFacts::sibling(&target, "-wal")]
            .into_iter()
            .enumerate()
        {
            if let Some(expected) = &before[index] {
                let mut source = access.open(&names[index])?;
                if FileState::of(&source.metadata()?) != *expected {
                    return Err(changed());
                }
                let mut output = std::fs::File::create_new(destination)?;
                let size = io::copy(
                    &mut Read::by_ref(&mut source).take(expected.length),
                    &mut output,
                )?;
                if size != expected.length || FileState::of(&source.metadata()?) != *expected {
                    return Err(changed());
                }
            }
        }
        if facts()? != before {
            return Err(changed());
        }
        Ok(Some(Self {
            path: target,
            _private: Some(private),
            files: Some(before),
        }))
    }
}

impl LogFacts {
    fn sibling(path: &std::path::Path, suffix: &str) -> PathBuf {
        let mut name = path.as_os_str().to_owned();
        name.push(suffix);
        PathBuf::from(name)
    }

    /// A `-wal` exists and the `-shm` does not: no provider has the
    /// database open, and the shared index could not be created.
    fn needs_private_index(path: &std::path::Path) -> bool {
        Self::sibling(path, "-wal").exists()
            && !Self::sibling(path, "-shm").try_exists().unwrap_or(true)
    }

    fn of(path: &std::path::Path) -> std::io::Result<Self> {
        use std::io::Read;
        let state = |p: &std::path::Path| -> std::io::Result<Option<FileState>> {
            match std::fs::metadata(p) {
                Ok(m) => Ok(Some(FileState::of(&m))),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(e) => Err(e),
            }
        };
        let wal = Self::sibling(path, "-wal");
        let wal_salt = match std::fs::File::open(&wal) {
            Ok(mut f) => {
                let mut header = [0u8; 24];
                match f.read_exact(&mut header) {
                    Ok(()) => Some(header[16..24].try_into().expect("eight bytes")),
                    Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => None,
                    Err(e) => return Err(e),
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(e),
        };
        Ok(Self {
            files: [state(path)?, state(&wal)?],
            wal_salt,
            shm: Self::sibling(path, "-shm").try_exists()?,
        })
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests;
