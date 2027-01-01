//! Bindings: one instance of a source on one input, with the settings it was
//! read with. A source module declares a [`InputFormat`]: how to find its inputs,
//! how to build its parser and its driver for one binding, and, for live
//! sources, how to capture into a spool. Staging, the daemon's binding runner,
//! `sinex-session`, replay and the NixOS catalog all work from the formats, so
//! adding a source touches only its own module (and one line in the registry
//! list).
use crate::drivers::api_cursor::{Api, ApiCursor};
use crate::drivers::append_file::{AppendFile, AppendState};
use crate::drivers::dir_snapshot::{DirSnapshot, DirState, Directory};
#[cfg(feature = "sqlite")]
use crate::drivers::sqlite_rows::{DatabaseExport, RowState, SqliteRows, Table};
use crate::drivers::{Acquired, DriverError};
use crate::registry::{Source, SourceSpec};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sinex_model::json::JsonExt;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::time::Instant;

/// What a binding was read with. Stored with the binding, so a replay reads
/// its materials exactly as the capture did (no guessed zones).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Settings {
    /// Runtime authority, supplied afresh when a stage is planned or resumed.
    #[serde(skip)]
    pub inputs: crate::input::InputAccess,
    /// The host the input is on.
    pub host: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub class: Option<sinex_model::Class>,
    /// IANA zone for sources whose records carry local times without one,
    /// resolved when the binding is planned.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub zone: Option<String>,
    /// The source's own options (a selection, a capture interval).
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub options: Value,
    /// When a staged export was taken, as the operator stated it
    /// (`YYYY-MM-DD` or an RFC 3339 instant). An export's readings are
    /// ordered by it, not by the file's modification time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export_date: Option<String>,
}

/// The reading order of an export taken at `date` (`YYYY-MM-DD`, the start
/// of that UTC day, or an RFC 3339 instant): its Unix time in nanoseconds,
/// the unit file modification times order undated exports in.
pub fn export_order(date: &str) -> Result<i64, String> {
    let at = match date.parse::<jiff::Timestamp>() {
        Ok(at) => at,
        Err(_) => date
            .parse::<jiff::civil::Date>()
            .map_err(|e| {
                format!("export date {date:?} is neither YYYY-MM-DD nor an RFC 3339 time: {e}")
            })?
            .to_zoned(jiff::tz::TimeZone::UTC)
            .map_err(|error| format!("export date {date:?}: {error}"))?
            .timestamp(),
    };
    i64::try_from(at.as_nanosecond())
        .map_err(|e| format!("export date {date:?} is out of range: {e}"))
}

impl Settings {
    pub fn new(host: impl Into<String>) -> Self {
        Self {
            host: host.into(),
            ..Self::default()
        }
    }

    /// The zone to read local times in: the configured one, or the planner's,
    /// resolved to its IANA name so it can be stored.
    pub fn with_zone(mut self, local: Option<&jiff::tz::TimeZone>) -> Result<Self, String> {
        let zone = match (&self.zone, local) {
            (None, Some(local)) => local.clone(),
            _ => self.zone()?,
        };
        self.zone = Some(
            zone.iana_name()
                .ok_or("the system time zone has no IANA name; pass --zone")?
                .to_owned(),
        );
        Ok(self)
    }

    /// The reading order of the export this binding reads, when its date was
    /// stated.
    pub fn export_order(&self) -> Result<Option<i64>, String> {
        self.export_date.as_deref().map(export_order).transpose()
    }

    /// The resolved zone; UTC only when none was ever recorded.
    pub fn zone(&self) -> Result<jiff::tz::TimeZone, String> {
        match &self.zone {
            Some(name) => jiff::tz::TimeZone::get(name).map_err(|e| format!("zone {name}: {e}")),
            None => Ok(jiff::tz::TimeZone::UTC),
        }
    }

    /// A string option.
    pub fn option(&self, key: &str) -> Option<&str> {
        self.options.str(key)
    }

    /// A declared boolean option from JSON or a command's key=value pair.
    pub fn boolean(&self, key: &str) -> Result<Option<bool>, String> {
        match self.options.get(key) {
            None => Ok(None),
            Some(Value::Bool(value)) => Ok(Some(*value)),
            Some(Value::String(value)) => value
                .parse::<bool>()
                .map(Some)
                .map_err(|e| format!("option {key}: expected true or false: {e}")),
            Some(_) => Err(format!("option {key}: expected true or false")),
        }
    }

    /// An unsigned option.
    pub fn number(&self, key: &str) -> Option<u64> {
        self.options.u64(key)
    }
}

/// One source on one input.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Binding {
    /// The position key: what the cursor and the stored materials are filed
    /// under.
    pub name: String,
    /// The [`SourceSpec::name`] it reads.
    pub source: String,
    /// The [`SourceSpec::parser`] it reads with. A name is shared by one
    /// source read different ways (a live capture and its lake lane, a
    /// database's tables); name and parser together pick the declaration.
    pub parser: String,
    /// The file, directory, database, spool or configuration it reads.
    pub input: PathBuf,
    /// The input as it was resolved when the binding was planned, which
    /// identifies it from then on: a later move of a symlink or a vanished
    /// input does not change what an existing binding reads.
    pub key_input: PathBuf,
    /// What part of the input it reads, for sources reading several things
    /// from one input (a table, a selection).
    pub part: Option<String>,
    pub settings: Settings,
}

/// What a binding reads. Discovery reuses a stored binding, its name and
/// cursor, for a planned binding with the same key.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct BindingKey {
    pub source: String,
    pub parser: String,
    pub host: String,
    pub input: PathBuf,
    pub part: Option<String>,
}

/// The resolved spelling of `input`, or `input` itself when it does not
/// resolve (not created yet, or gone).
pub fn resolved(input: &Path) -> PathBuf {
    std::fs::canonicalize(input).unwrap_or_else(|_| input.to_path_buf())
}

/// The key input a stored binding recorded, or, for one stored before keys
/// were, its input resolved now; recording the binding again stores it.
pub fn stored_key_input(input: &str, key_input: Option<&str>) -> PathBuf {
    match key_input {
        Some(key_input) => key_input.into(),
        None => resolved(Path::new(input)),
    }
}

impl Binding {
    /// Poll a local API at this binding's input with its captured host.
    pub fn api<A: Api + Send + 'static>(&self, build: fn(PathBuf, String) -> A) -> Reading {
        polled(ApiCursor {
            api: build(self.input.clone(), self.settings.host.clone()),
        })
    }

    pub fn directory(&self, directory: Directory) -> DirSnapshot {
        directory.at(self.input.clone(), self.settings.host.clone())
    }

    #[cfg(feature = "sqlite")]
    pub fn rows(&self, table: Table) -> Reading {
        self.rows_with_access(table, crate::input::InputAccess::Local)
    }

    #[cfg(feature = "sqlite")]
    pub fn rows_with_access(&self, table: Table, access: crate::input::InputAccess) -> Reading {
        table
            .at(self.input.clone(), self.settings.host.clone())
            .reading(access)
    }

    /// A binding of `spec` on `input`, named `spec:input@host`.
    pub fn of(spec: &SourceSpec, input: &Path, settings: Settings) -> Self {
        Self {
            name: format!("{}:{}@{}", spec.name, input.display(), settings.host),
            source: spec.name.to_owned(),
            parser: spec.parser.to_owned(),
            input: input.to_path_buf(),
            key_input: match &settings.inputs {
                crate::input::InputAccess::Local => resolved(input),
                crate::input::InputAccess::Within(_) => input.to_path_buf(),
            },
            part: None,
            settings,
        }
    }

    /// The same binding reading `part` of its input, with the part in its
    /// name.
    pub fn named(mut self, part: &str) -> Self {
        self.name = format!(
            "{}:{}#{part}@{}",
            self.source,
            self.input.display(),
            self.settings.host
        );
        self.part = Some(part.to_owned());
        self
    }

    pub fn key(&self) -> BindingKey {
        BindingKey {
            source: self.source.clone(),
            parser: self.parser.clone(),
            host: self.settings.host.clone(),
            input: self.key_input.clone(),
            part: self.part.clone(),
        }
    }
}

/// A material the binding stored, offered to a reader rebuilding what it
/// remembers after a restart.
pub struct StoredMaterial {
    /// Admitted prefix, shown by the current cursor or the newer part's
    /// immutable previous_through. None when neither was stored.
    pub admitted: Option<u64>,
    pub reference: sinex_model::MaterialRef,
    /// Its bytes, read from the content store when asked for.
    pub bytes: std::sync::Arc<dyn crate::drain::RecordRead>,
    /// Whether it belongs to the same revision of the input as the newest
    /// material offered.
    pub same_revision: bool,
}

impl StoredMaterial {
    pub fn admitted_through(&self) -> Result<u64, DriverError> {
        self.admitted
            .filter(|through| *through <= self.reference.length)
            .ok_or_else(|| {
                DriverError::Cursor(format!(
                    "stored material {} has a missing or contradictory admitted prefix",
                    self.reference.id
                ))
            })
    }
}

/// A binding polled alone. A reader that remembers what it read rebuilds that
/// memory before its first poll, from the memory it saved with its cursor and
/// the stored materials after it, so a restart reads only what changed. A
/// material only partly admitted when the process stopped is not resumed: the
/// reader reads on from the committed cursor.
pub trait Reader: Send {
    /// A reader must explicitly carry the stage permission to each file it opens.
    fn stage_from(&mut self, access: crate::input::InputAccess) -> Result<(), String> {
        access.require_local()
    }
    /// Read a SQLite export from its retained image, never reopen its logical path.
    #[cfg(feature = "sqlite")]
    fn stage_database(&mut self, _export: std::sync::Arc<DatabaseExport>) -> Result<(), String> {
        Err("this reader does not accept a SQLite export".into())
    }
    /// Metadata used to skip an unchanged, fully consumed append input.
    fn append_file_facts(&self) -> Option<sinex_model::ObservationFacts> {
        None
    }

    /// The native endpoint behind a line spool. Its identity is independent
    /// of the directory where the capture program queues bytes.
    fn line_input(&self) -> Option<sinex_model::InputRef> {
        None
    }

    /// How this reader consumes a spool owned by the capture process.
    fn spool(&self) -> Option<crate::drivers::spool_health::Spool> {
        self.line_input()
            .map(|_| crate::drivers::spool_health::Spool::Lines)
    }

    /// The newest material of the stored history this reader rebuilds its
    /// memory from, given the committed cursor; `None` when it remembers
    /// nothing.
    fn history_from(&self, _cursor: &Value) -> Option<sinex_model::MaterialId> {
        None
    }

    /// One stored material, newest first along its sequence of parts. Returns
    /// whether to go on with the one before it.
    fn restore(&mut self, _cursor: &Value, _material: StoredMaterial) -> Result<bool, DriverError> {
        Ok(false)
    }

    /// The memory this reader saved at the end of an older part, offered
    /// after every part newer than it; what a newer part decided stays.
    /// Returns whether older metadata is still needed for original locations.
    fn restore_memory(
        &mut self,
        _memory: &[u8],
        _memory_part: Option<&sinex_model::MaterialRef>,
        _admitted: Option<u64>,
    ) -> Result<bool, DriverError> {
        Ok(false)
    }

    /// Called once the history has been offered.
    fn restored(&mut self) -> Result<(), DriverError> {
        Ok(())
    }

    /// The input configures a provider whose history can predate the file.
    /// A new configuration file does not establish a new, empty provider.
    fn provider_history(&self) -> bool {
        false
    }

    /// The cursor from which only what the input gains after now is read,
    /// for a binding seen for the first time while its input already holds
    /// bytes. `None` when the format cannot cut existing records from new
    /// ones reliably: the binding then reads nothing until its history is
    /// accepted.
    fn follow_from(&mut self, _clock: crate::Clock) -> Result<Option<Value>, DriverError> {
        Ok(None)
    }

    fn poll(&mut self, clock: crate::Clock, cursor: &Value) -> Result<Acquired, DriverError>;

    /// One live turn. A stream may leave a small tail in its durable spool
    /// until the given deadline. Explicit reads and drains always use poll.
    fn poll_live(
        &mut self,
        clock: crate::Clock,
        cursor: &Value,
        _now: Instant,
    ) -> Result<ControlFlow<Instant, Acquired>, DriverError> {
        self.poll(clock, cursor).map(ControlFlow::Continue)
    }

    /// Whether the last poll looked at its input. A reader that held off (a
    /// provider's backoff, its own interval between requests) made no
    /// observation: the binding's recorded outcome stays what the last look
    /// left, a failure included.
    fn looked(&self) -> bool {
        true
    }

    /// Whether a poll waits for a service on the network. The daemon reads
    /// such inputs beside the local ones, which never wait for them.
    fn remote(&self) -> bool {
        false
    }

    /// The last poll observed more already-captured input after its acquisition.
    /// A normal turn may continue within its work budget; an active input waits.
    fn has_more(&self) -> bool {
        false
    }

    /// Apply the admission acknowledgment to cached reader state and delete spool
    /// files the committed cursor has passed.
    fn committed(&mut self, cursor: &Value) -> Result<usize, DriverError> {
        self.release_spool(cursor, &std::collections::HashSet::new())
    }

    /// Remove passed files from an owned spool, keeping exact original names
    /// held by failed capture ranges. A staged reader never owns its input.
    fn release_spool(
        &mut self,
        _cursor: &Value,
        _held: &std::collections::HashSet<&std::ffi::OsStr>,
    ) -> Result<usize, DriverError> {
        Ok(0)
    }
}

/// How a format finds its inputs: the bindings for `input`.
pub type Plan = fn(&Path, &Settings, &mut Walk) -> Result<Vec<Binding>, String>;
/// The parser of one binding.
pub type SourceFor = fn(&Binding) -> Result<Box<dyn Source>, String>;
/// How a binding is read: polled alone, or in a pass over a stored file
/// shared with every compatible binding of that file.
pub enum Reading {
    Polled(Box<dyn Reader>),
    #[cfg(feature = "archives")]
    Shared(Box<dyn crate::shared_pass::SharedPass>),
}

impl Reading {
    /// The reader of a binding that is polled alone.
    pub fn into_polled(self) -> Result<Box<dyn Reader>, String> {
        match self {
            Reading::Polled(reader) => Ok(reader),
            #[cfg(feature = "archives")]
            Reading::Shared(shared) => Err(format!(
                "{} is read in a pass shared with its other bindings, not polled",
                shared.path().display()
            )),
        }
    }
}

/// The driver of one binding.
type ReaderFor = fn(crate::Clock, &Binding) -> Result<Reading, String>;
/// Live capture of one binding into its spool, until stopped or until the
/// source ends; the number of captured lines or segments.
pub use crate::discovery::Capture;

/// An input format and the sources that read it: what `stage --parser
/// FORMAT`, `sources.json` and `sinex-session` name.
#[derive(Debug)]
pub struct InputFormat {
    pub name: &'static str,
    /// The structures `stage PATH` recognises as this format's input
    /// ([`crate::stage`]). Empty for a format that is assigned only by name
    /// or found at its canonical location.
    pub accepts: &'static [crate::stage::Structure],
    pub discovery: crate::discovery::DiscoverySpec,
    pub discover: crate::discovery::Discover,
    pub specs: fn() -> Vec<&'static SourceSpec>,
    /// `None` for sources written only through another path (the API's
    /// requests, the crawl command): they are replayable but not planned from
    /// a path, and discovery reports them as on demand.
    pub plan: Option<Plan>,
    pub source: SourceFor,
    pub reader: Option<ReaderFor>,
    pub capture: Option<Capture>,
    /// Whether a capture that starts again reads what happened while it did
    /// not run (the journal). Any other capture records that time as a gap.
    pub catches_up: bool,
}

impl InputFormat {
    /// Resolve the spool layout through the bound reader, including capture
    /// sources without a launcher in the calling process.
    pub fn spool_reader(
        &self,
        clock: crate::Clock,
        binding: &Binding,
    ) -> Result<(Box<dyn Reader>, crate::drivers::spool_health::Spool), String> {
        let missing = || format!("{}: no spool reader", self.name);
        let reader = self.reader.ok_or_else(missing)?(clock, binding)?.into_polled()?;
        let layout = reader.spool().ok_or_else(missing)?;
        Ok((reader, layout))
    }

    /// Explicit plans cannot silently omit part of the selected tree.
    pub fn plan(&self, path: &Path, settings: &Settings) -> Result<Vec<Binding>, String> {
        let plan = self
            .plan
            .ok_or_else(|| format!("{} is not read from a path", self.name))?;
        let mut walk = Walk::default();
        let bindings = plan(path, settings, &mut walk)?;
        walk.complete()?;
        Ok(bindings)
    }

    /// Whether this format reads `spec_name`.
    pub fn reads(&self, spec_name: &str) -> bool {
        (self.specs)().iter().any(|s| s.name == spec_name)
    }

    /// Whether `spec`'s records are written only on request: there is no
    /// input to discover, so silence means nothing.
    pub fn on_demand(&self, spec: &SourceSpec) -> bool {
        self.plan.is_none() || spec.intake == crate::registry::Intake::Request
    }
}

/// One binding of `spec` on `input` as given.
pub fn single(spec: &SourceSpec, input: &Path, settings: &Settings) -> Vec<Binding> {
    vec![Binding::of(spec, input, settings.clone())]
}

/// Accept every file.
pub fn any(_: &Path) -> bool {
    true
}

/// A discovery pass can keep independent bindings when another branch
/// fails. Explicit staging must instead reject an incomplete selection.
#[derive(Default)]
pub struct Walk {
    pub local_zone: Option<jiff::tz::TimeZone>,
    pub failures: std::collections::BTreeMap<PathBuf, std::io::Error>,
}

#[derive(Clone, Copy)]
pub enum Links {
    Follow,
    Skip,
}

impl Walk {
    pub fn complete(self) -> Result<(), String> {
        if let Some((path, error)) = self.failures.into_iter().next() {
            return Err(format!("{}: {error}", path.display()));
        }
        Ok(())
    }

    /// Bindings of `spec` for each file `keep` accepts under `input` (or `input`
    /// itself when it is a file), in name order.
    pub fn per_file(
        &mut self,
        spec: &SourceSpec,
        input: &Path,
        settings: &Settings,
        recursive: bool,
        keep: fn(&Path) -> bool,
    ) -> Result<Vec<Binding>, String> {
        Ok(self
            .files(input, recursive, keep, &settings.inputs)?
            .into_iter()
            .map(|f| Binding::of(spec, &f, settings.clone()))
            .collect())
    }

    pub fn files(
        &mut self,
        path: &Path,
        recursive: bool,
        keep: fn(&Path) -> bool,
        access: &crate::input::InputAccess,
    ) -> Result<Vec<PathBuf>, String> {
        self.select(path, access, Links::Follow, |name, dir| {
            if dir { recursive } else { keep(name) }
        })
    }

    /// The caller selects which directories to enter and which files to keep.
    /// Operator links may alias a directory. Enter it once, by device and inode.
    /// Confined discovery never follows a link even when local discovery would.
    pub fn select(
        &mut self,
        path: &Path,
        access: &crate::input::InputAccess,
        links: Links,
        keep: impl Fn(&Path, bool) -> bool,
    ) -> Result<Vec<PathBuf>, String> {
        use crate::input::InputAccess;
        use std::os::unix::fs::MetadataExt;
        let root = access
            .metadata(path)
            .map_err(|e| format!("{}: {e}", path.display()))?;
        if root.is_file() {
            return Ok(vec![path.to_owned()]);
        }
        let mut files = Vec::new();
        let mut visited = std::collections::HashSet::from([(root.dev(), root.ino())]);
        let mut dirs = vec![path.to_owned()];
        while let Some(dir) = dirs.pop() {
            let entries = match access.entries(&dir) {
                Ok(entries) => entries,
                Err(error) if dir != path && matches!(access, InputAccess::Local) => {
                    self.failures.insert(dir, error);
                    continue;
                }
                Err(error) => return Err(format!("{}: {error}", dir.display())),
            };
            for entry in entries {
                let entry = match entry {
                    Ok(entry) => entry,
                    Err(error) if matches!(access, InputAccess::Local) => {
                        self.failures.insert(dir.clone(), error);
                        continue;
                    }
                    Err(error) => return Err(format!("{}: {error}", dir.display())),
                };
                let name = dir.join(entry.file_name());
                let metadata = match (access, links) {
                    (InputAccess::Local, Links::Skip) | (InputAccess::Within(_), Links::Follow) => {
                        access.symlink_metadata(&name)
                    }
                    _ => access.metadata(&name),
                };
                let metadata = match metadata {
                    Ok(m) => m,
                    Err(error) if matches!(access, InputAccess::Local) => {
                        self.failures.insert(name, error);
                        continue;
                    }
                    Err(error) => return Err(format!("{}: {error}", name.display())),
                };
                if metadata.is_dir() {
                    if keep(&name, true) && visited.insert((metadata.dev(), metadata.ino())) {
                        dirs.push(name);
                    }
                } else if (metadata.is_file()
                    || (metadata.is_symlink() && matches!(access, InputAccess::Within(_))))
                    && keep(&name, false)
                {
                    files.push(name);
                }
            }
        }
        files.sort();
        Ok(files)
    }
}

/// A driver polled independently of other bindings.
pub fn polled(driver: impl Reader + 'static) -> Reading {
    Reading::Polled(Box::new(driver))
}

/// An export archive, read in a pass shared with the other bindings of it.
#[cfg(feature = "archives")]
pub fn shared(driver: crate::drivers::export_archive::ExportArchive) -> Reading {
    Reading::Shared(Box::new(driver))
}

/// An append-only file read with state about the records it stored, so a
/// rewrite is aligned rather than read again. The newest material is held
/// until all of it is admitted, so a failed admission retries the same bytes.
pub struct Appended {
    access: crate::input::InputAccess,
    held: Option<crate::drivers::held::HeldMaterial>,
    driver: AppendFile,
    state: AppendState,
    /// The tail rebuilt during a restart, newest record first.
    tail: Option<crate::drivers::append_file::AppendTail>,
    /// Where in the file the part restored before this one (the next newer
    /// part) begins.
    newer_part_begins: Option<u64>,
}

pub fn appended(driver: AppendFile) -> Reading {
    Reading::Polled(Box::new(Appended {
        access: crate::input::InputAccess::Local,
        held: None,
        driver,
        state: AppendState::default(),
        tail: None,
        newer_part_begins: None,
    }))
}

impl Reader for Appended {
    fn stage_from(&mut self, access: crate::input::InputAccess) -> Result<(), String> {
        self.access = access;
        Ok(())
    }
    fn append_file_facts(&self) -> Option<sinex_model::ObservationFacts> {
        // Failed lookups invalidate the skip hint. The poll reports the reason.
        match self.access.revision(&self.driver.path) {
            Ok(facts) => Some(facts),
            Err(error) => {
                eprintln!(
                    "cannot check append input {} before polling: {error}",
                    self.driver.path.display()
                );
                None
            }
        }
    }

    fn history_from(&self, cursor: &Value) -> Option<sinex_model::MaterialId> {
        crate::drivers::cursor_material(cursor).map(|(material, _)| material)
    }

    fn restore(&mut self, cursor: &Value, material: StoredMaterial) -> Result<bool, DriverError> {
        if !material.same_revision {
            return Ok(false);
        }
        if crate::drivers::cursor_material(cursor)
            .is_some_and(|(id, _)| id == material.reference.id)
        {
            // A failed walk can be retried on the same reader from its
            // committed material. Discard any incomplete tail from that walk.
            self.tail = None;
            self.newer_part_begins = None;
        }
        let (begins, more) = self.driver.restore_part(
            &material,
            self.newer_part_begins,
            self.tail.get_or_insert_with(Default::default),
        )?;
        self.newer_part_begins = Some(begins);
        Ok(more)
    }

    fn restored(&mut self) -> Result<(), DriverError> {
        self.newer_part_begins = None;
        if let Some(tail) = self.tail.take() {
            self.state = tail.into_state()?;
        }
        Ok(())
    }

    fn committed(&mut self, cursor: &Value) -> Result<usize, DriverError> {
        if self.held.as_ref().is_some_and(|held| held.admitted(cursor)) {
            self.held = None;
        }
        Ok(0)
    }

    fn follow_from(&mut self, clock: crate::Clock) -> Result<Option<Value>, DriverError> {
        self.driver.follow(clock, &self.access).map(Some)
    }

    fn poll(&mut self, clock: crate::Clock, cursor: &Value) -> Result<Acquired, DriverError> {
        self.committed(cursor)?;
        if let Some(held) = &self.held {
            return held.acquired(cursor);
        }
        let acquired = self
            .driver
            .acquire(clock, cursor, &mut self.state, &self.access)?;
        if acquired.material.is_none() {
            return Ok(acquired);
        }
        let held = crate::drivers::held::HeldMaterial::hold(acquired, cursor)?;
        let acquired = held.acquired(cursor)?;
        self.held = Some(held);
        Ok(acquired)
    }
}

/// A SQLite table read with state about rows that can still change.
#[cfg(feature = "sqlite")]
pub struct Rows {
    driver: SqliteRows,
    state: RowState,
}

#[cfg(feature = "sqlite")]
impl SqliteRows {
    pub(crate) fn reading(self, access: crate::input::InputAccess) -> Reading {
        let mut state = RowState::default();
        state.access = access;
        Reading::Polled(Box::new(Rows {
            driver: self,
            state,
        }))
    }
}

#[cfg(feature = "sqlite")]
impl Reader for Rows {
    fn stage_database(&mut self, export: std::sync::Arc<DatabaseExport>) -> Result<(), String> {
        self.state.export = Some(export);
        Ok(())
    }

    fn stage_from(&mut self, access: crate::input::InputAccess) -> Result<(), String> {
        self.state.access = access;
        Ok(())
    }

    fn follow_from(&mut self, _clock: crate::Clock) -> Result<Option<Value>, DriverError> {
        self.driver.follow_from(&self.state.access)
    }

    /// An appended table needs only its cursor, so it reads no history.
    fn history_from(&self, cursor: &Value) -> Option<sinex_model::MaterialId> {
        match self.driver.table.changes {
            crate::drivers::sqlite_rows::Changes::InPlace { .. }
            | crate::drivers::sqlite_rows::Changes::InPlaceWithExpiry { .. } => {
                crate::drivers::cursor_material(cursor).map(|(material, _)| material)
            }
            crate::drivers::sqlite_rows::Changes::Appended => None,
        }
    }

    fn restore(&mut self, _cursor: &Value, material: StoredMaterial) -> Result<bool, DriverError> {
        let admitted = material.admitted_through()?;
        let mut bytes = vec![
            0;
            usize::try_from(admitted).map_err(|e| {
                DriverError::Read(format!(
                    "a stored row part of {admitted} bytes exceeds the address space: {e}"
                ))
            })?
        ];
        material.bytes.read_exact_at(0, &mut bytes)?;
        self.state.remember_rows(material.reference.id, &bytes);
        Ok(true)
    }

    fn restore_memory(
        &mut self,
        memory: &[u8],
        memory_part: Option<&sinex_model::MaterialRef>,
        admitted: Option<u64>,
    ) -> Result<bool, DriverError> {
        let _ = (memory_part, admitted);
        self.state.remember_saved(memory).map(|()| false)
    }

    fn restored(&mut self) -> Result<(), DriverError> {
        self.state.restored();
        Ok(())
    }

    fn committed(&mut self, cursor: &Value) -> Result<usize, DriverError> {
        self.state.release_admitted(cursor);
        Ok(0)
    }

    fn poll(&mut self, clock: crate::Clock, cursor: &Value) -> Result<Acquired, DriverError> {
        self.driver.poll(clock, cursor, &mut self.state)
    }
}

/// A directory walked snapshot by snapshot. The committed cursor confirms
/// what the reader remembers of each walk; an unfinished bundle is held for
/// retry. A restart remembers which files the admitted bundles hold, and the
/// next walk reads them again; admission suppresses the repeats.
struct Walked {
    driver: DirSnapshot,
    state: DirState,
    excluded: Vec<PathBuf>,
}

pub fn walked(driver: DirSnapshot) -> Reading {
    walked_excluding(driver, Vec::new())
}

/// Subtrees another source reads are left out of this directory walk.
pub fn walked_excluding(driver: DirSnapshot, excluded: Vec<PathBuf>) -> Reading {
    Reading::Polled(Box::new(Walked {
        driver,
        state: DirState::default(),
        excluded,
    }))
}

impl Reader for Walked {
    fn stage_from(&mut self, access: crate::input::InputAccess) -> Result<(), String> {
        self.state.access = access;
        Ok(())
    }
    fn history_from(&self, cursor: &Value) -> Option<sinex_model::MaterialId> {
        crate::drivers::cursor_material(cursor).map(|(material, _)| material)
    }

    fn restore(&mut self, _cursor: &Value, material: StoredMaterial) -> Result<bool, DriverError> {
        let admitted = material.admitted_through()?;
        self.state.restore_part(
            &material.reference,
            admitted,
            self.driver.directory.removed_at_source,
        )
    }

    fn restore_memory(
        &mut self,
        memory: &[u8],
        memory_part: Option<&sinex_model::MaterialRef>,
        admitted: Option<u64>,
    ) -> Result<bool, DriverError> {
        self.state.restore_checkpoint(
            memory,
            memory_part,
            admitted,
            self.driver.directory.removed_at_source,
        )
    }

    fn restored(&mut self) -> Result<(), DriverError> {
        if self.driver.directory.removed_at_source {
            self.state.check_locations()?;
        }
        self.state.finish_remembering();
        Ok(())
    }

    fn committed(&mut self, cursor: &Value) -> Result<usize, DriverError> {
        self.state.committed(cursor);
        Ok(0)
    }

    fn poll(&mut self, clock: crate::Clock, cursor: &Value) -> Result<Acquired, DriverError> {
        self.driver
            .poll_excluding(clock, cursor, &mut self.state, &self.excluded)
    }
}

#[cfg(test)]
mod tests;
