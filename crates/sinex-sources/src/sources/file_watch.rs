//! Changes to files under watched directories, as the kernel reports them
//! (inotify through `notify`), on `LiveStream`. The kernel keeps no history of
//! these, so capture spools each change as it arrives.
//!
//! Capture watches configured roots, excluding configured directory names and
//! subtrees before walking or spooling. It also excludes its own spool. New
//! directories are watched as they appear, and moved-out trees are unwatched.
//! Symlinks are not followed. Refused watches are recorded as unwatched, so
//! a capture gap does not look like silence.
//!
//! This records that a file changed, not what it contains; reading contents is
//! the directory-snapshot driver's job (it must also check that a symlink
//! inside a root does not lead outside it).
//!
//! Options: absolute `roots`, basenames in `skip`, absolute `excluded_roots`.
//! Omitting `skip` selects `.git`, `target`, `node_modules`, `.direnv` and
//! `__pycache__`; an explicit empty list disables them; a root is not excluded
//! by its own basename. Create, write and metadata notifications for
//! recognized SQLite `-shm` files are skipped, checked on the file itself,
//! because SQLite changes that index during reads; WAL changes, moves,
//! renames and deletions are still recorded.
use notify::event::{
    AccessKind, AccessMode, CreateKind, EventKind, ModifyKind, RemoveKind, RenameMode,
};
use notify::{RecursiveMode, Watcher};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use sinex_model::Class;
use sinex_model::event_types::machine::FileChanged;
use sinex_model::json::JsonExt;
use sinex_source_core::InputFormat;
use sinex_source_core::RecordError;
use sinex_source_core::RecordResult;
use sinex_source_core::discovery::{CaptureStream, CapturedBy, DiscoverySpec};
use sinex_source_core::drivers::live_stream::{self, Rotation, SpoolWriter};
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{Stateless, StatelessParser};
use std::collections::BTreeSet;
use std::io::Read;
use std::os::unix::ffi::OsStrExt;
use std::path::{Component, Path, PathBuf};
use std::sync::mpsc;
use std::time::{Duration, Instant};

pub const SPEC: SourceSpec = SourceSpec {
    name: "machine.file-watch",
    intake: Intake::Input(Shape::LiveStream),
    expect: Expectation::continuous_days(1),
    purpose: "work episodes, project attribution and recall",
    parser: "file-watch",
    parser_version: 3,
    event_types: &["file.changed", "capture.gap"],
    framer: sinex_source_core::Framer::LINES,
    // Paths name projects, people and documents.
    ..SourceSpec::of_class(Class::Guarded)
};

/// Defaults applied when capture options omit the skip list.
fn default_skip() -> Vec<String> {
    [".git", "target", "node_modules", ".direnv", "__pycache__"]
        .map(str::to_owned)
        .into()
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Roots {
    #[serde(default)]
    pub roots: Vec<PathBuf>,
    /// Directory names not watched below a root (at any depth).
    #[serde(default = "default_skip")]
    pub skip: Vec<String>,
    /// Paths and their descendants excluded even when also listed as roots.
    #[serde(default)]
    pub excluded_roots: Vec<PathBuf>,
}

impl Roots {
    fn from_settings(settings: &sinex_source_core::Settings) -> Result<Self, String> {
        let options = if settings.options.is_null() {
            json!({})
        } else {
            settings.options.clone()
        };
        let roots: Self = serde_json::from_value(options)
            .map_err(|error| format!("file-watch options: {error}"))?;
        roots.validate_options()?;
        Ok(roots)
    }

    fn validate(&self) -> Result<(), String> {
        if self.roots.is_empty() {
            return Err("file-watch: no roots to watch".into());
        }
        self.validate_options()
    }

    fn validate_options(&self) -> Result<(), String> {
        for (name, paths) in [
            ("roots", &self.roots),
            ("excluded_roots", &self.excluded_roots),
        ] {
            for path in paths {
                if !path.is_absolute() || path.components().any(|part| part == Component::ParentDir)
                {
                    return Err(format!(
                        "file-watch {name}: {} must be absolute without '..'",
                        path.display()
                    ));
                }
            }
        }
        for name in &self.skip {
            if name.is_empty()
                || name.contains('/')
                || Path::new(name).components().count() != 1
                || !matches!(
                    Path::new(name).components().next(),
                    Some(Component::Normal(_))
                )
            {
                return Err(format!(
                    "file-watch skip: {name:?} must be a directory name"
                ));
            }
        }
        Ok(())
    }

    /// Names are compared as path components, never as substrings. An explicit
    /// root can itself have a skipped name; an excluded subtree always wins.
    fn includes(&self, path: &Path, is_dir: bool) -> bool {
        if self
            .excluded_roots
            .iter()
            .any(|root| path.starts_with(root))
        {
            return false;
        }
        self.roots.iter().any(|root| {
            let Ok(relative) = path.strip_prefix(root) else {
                return false;
            };
            let mut parts = relative.components().peekable();
            while let Some(part) = parts.next() {
                if (is_dir || parts.peek().is_some())
                    && self
                        .skip
                        .iter()
                        .any(|skip| skip.as_bytes() == part.as_os_str().as_bytes())
                {
                    return false;
                }
            }
            true
        })
    }
}

fn path_json(path: &Path) -> Value {
    match std::str::from_utf8(path.as_os_str().as_bytes()) {
        Ok(text) => json!(text),
        Err(_) => {
            json!({"hex": path.as_os_str().as_bytes().iter().map(|b| format!("{b:02x}")).collect::<String>()})
        }
    }
}

/// The directories to watch under `dir`, skipping declared names and not
/// following symlinks. Directories that cannot be read are returned
/// separately, so capture can record them.
pub fn directories(dir: &Path, roots: &Roots) -> (Vec<PathBuf>, Vec<(PathBuf, String)>) {
    directories_until(dir, roots, || false)
}

fn directories_until(
    dir: &Path,
    roots: &Roots,
    mut stopped: impl FnMut() -> bool,
) -> (Vec<PathBuf>, Vec<(PathBuf, String)>) {
    let mut out = Vec::new();
    let mut unreadable = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        if stopped() {
            break;
        }
        if !roots.includes(&d, true) {
            continue;
        }
        let metadata = match std::fs::symlink_metadata(&d) {
            Ok(metadata) => metadata,
            Err(error) => {
                unreadable.push((d, error.to_string()));
                continue;
            }
        };
        if metadata.is_symlink() {
            unreadable.push((d, "symbolic links are not watched".into()));
            continue;
        }
        let entries = match std::fs::read_dir(&d) {
            Ok(entries) => entries,
            Err(error) => {
                unreadable.push((d, error.to_string()));
                continue;
            }
        };
        out.push(d.clone());
        for entry in entries {
            if stopped() {
                break;
            }
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) => {
                    unreadable.push((d.clone(), error.to_string()));
                    continue;
                }
            };
            match entry.file_type() {
                Ok(kind) if kind.is_dir() && !kind.is_symlink() => stack.push(entry.path()),
                Ok(_) => {}
                Err(error) => unreadable.push((entry.path(), error.to_string())),
            }
        }
    }
    (out, unreadable)
}

/// The change, in this source's own stable words.
fn change_of(kind: &EventKind) -> Option<(&'static str, Option<bool>)> {
    Some(match kind {
        EventKind::Create(CreateKind::Folder) => ("created", Some(true)),
        EventKind::Create(CreateKind::File) => ("created", Some(false)),
        EventKind::Create(_) => ("created", None),
        EventKind::Remove(RemoveKind::Folder) => ("removed", Some(true)),
        EventKind::Remove(RemoveKind::File) => ("removed", Some(false)),
        EventKind::Remove(_) => ("removed", None),
        EventKind::Modify(ModifyKind::Name(RenameMode::Both)) => ("renamed", None),
        EventKind::Modify(ModifyKind::Name(RenameMode::From)) => ("moved_from", None),
        EventKind::Modify(ModifyKind::Name(RenameMode::To)) => ("moved_to", None),
        EventKind::Modify(ModifyKind::Name(_)) => ("renamed", None),
        EventKind::Modify(ModifyKind::Metadata(_)) => ("attributes", None),
        EventKind::Modify(_) => ("modified", None),
        EventKind::Access(AccessKind::Close(AccessMode::Write)) => ("written", Some(false)),
        // Opens and reads are not watched; anything else is kept as `other`.
        EventKind::Access(_) => return None,
        EventKind::Any | EventKind::Other => ("other", None),
    })
}

fn spool_line(spool: &mut SpoolWriter, line: &Value) -> std::io::Result<()> {
    spool.append_json(spool.now(), line)
}

/// SQLite's transient WAL index has two native-endian version fields and
/// occupies whole 32 KiB pages. The suffix alone does not identify it.
/// https://www.sqlite.org/walformat.html#the_wal_index_file_format
fn sqlite_shared_memory(path: &Path) -> bool {
    use rustix::fs::{Mode, OFlags, open};
    if !path
        .file_name()
        .is_some_and(|name| name.as_bytes().ends_with(b"-shm"))
    {
        return false;
    }
    let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK;
    let Ok(fd) = open(path, flags, Mode::empty()) else {
        return false;
    };
    let mut file = std::fs::File::from(fd);
    let Ok(metadata) = file.metadata() else {
        return false;
    };
    if !metadata.is_file() || !metadata.len().is_multiple_of(32_768) {
        return false;
    }
    let mut header = [0; 52];
    let version = 3_007_000_u32.to_ne_bytes();
    file.read_exact(&mut header).is_ok() && header[..4] == version && header[48..] == version
}

/// Watch `roots` and spool file changes until `duration` elapses (forever when
/// `None`). Returns the number of records spooled.
pub fn capture(
    clock: sinex_source_core::Clock,
    roots: &Roots,
    spool: &Path,
    duration: Option<Duration>,
) -> std::io::Result<u64> {
    capture_until(
        roots,
        spool,
        &sinex_source_core::capture::CaptureStop::new(clock, duration),
    )
}

fn capture_until(
    roots: &Roots,
    spool: &Path,
    stop: &sinex_source_core::capture::CaptureStop,
) -> std::io::Result<u64> {
    roots.validate().map_err(std::io::Error::other)?;
    let mut roots = roots.clone();
    let mut writer = SpoolWriter::open_unwatched(stop.clock(), spool, Rotation::default())?;
    // Capturing the output of capture creates an unbounded feedback loop.
    roots.excluded_roots.push(std::path::absolute(spool)?);
    roots.excluded_roots.push(std::fs::canonicalize(spool)?);
    let (tx, rx) = mpsc::channel::<notify::Result<notify::Event>>();
    let mut watcher = notify::recommended_watcher(tx).map_err(std::io::Error::other)?;
    let mut count = 0u64;
    let limit = std::fs::read_to_string("/proc/sys/fs/inotify/max_user_watches")
        .ok()
        .map(|s| s.trim().to_owned());
    let mut watched = BTreeSet::<PathBuf>::new();
    let mut watch_tree = |change: WatchChange,
                          dir: &Path,
                          writer: &mut SpoolWriter,
                          count: &mut u64|
     -> std::io::Result<()> {
        if matches!(change, WatchChange::Remove) {
            let paths: Vec<_> = watched
                .range(dir.to_path_buf()..)
                .take_while(|path| path.starts_with(dir))
                .cloned()
                .collect();
            for path in paths {
                watched.remove(&path);
                // notify may already have removed a moved or deleted watch.
                if let Err(error) = watcher.unwatch(&path)
                    && !matches!(error.kind, notify::ErrorKind::WatchNotFound)
                {
                    spool_line(
                        writer,
                        &json!({"kind": "unwatched", "paths": [path_json(&path)], "note": error.to_string()}),
                    )?;
                    *count += 1;
                }
            }
            return Ok(());
        }
        let (dirs, unreadable) = directories_until(dir, &roots, || stop.stopped());
        for d in dirs {
            if stop.stopped() {
                return Ok(());
            }
            if let Err(e) = watcher.watch(&d, RecursiveMode::NonRecursive) {
                let note = match e.kind {
                    notify::ErrorKind::MaxFilesWatch => format!(
                        "inotify watch limit reached (fs.inotify.max_user_watches = {})",
                        limit.as_deref().unwrap_or("unknown")
                    ),
                    _ => e.to_string(),
                };
                spool_line(
                    writer,
                    &json!({"kind": "unwatched", "paths": [path_json(&d)], "note": note}),
                )?;
                *count += 1;
            } else {
                watched.insert(d);
            }
        }
        for (d, why) in unreadable {
            spool_line(
                writer,
                &json!({"kind": "unwatched", "paths": [path_json(&d)], "note": why}),
            )?;
            *count += 1;
        }
        Ok(())
    };
    for root in &roots.roots {
        watch_tree(WatchChange::Add, root, &mut writer, &mut count)?;
    }
    if !stop.stopped() {
        writer.watching()?;
    }
    writer.sync()?;
    let mut last_sync = Instant::now();
    loop {
        if stop.stopped() {
            break;
        }
        let wait = Duration::from_millis(100);
        match rx.recv_timeout(wait) {
            Ok(Ok(event)) => {
                capture_event(&event, &roots, &mut writer, &mut count, &mut watch_tree)?;
            }
            Ok(Err(e)) => {
                spool_line(
                    &mut writer,
                    &json!({"kind": "other", "paths": [], "note": e.to_string()}),
                )?;
                count += 1;
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
        if last_sync.elapsed() >= Duration::from_secs(1) {
            writer.sync()?;
            last_sync = Instant::now();
        }
    }
    writer.sync()?;
    Ok(count)
}

#[derive(Clone, Copy)]
enum WatchChange {
    Add,
    Remove,
}

fn capture_event(
    event: &notify::Event,
    roots: &Roots,
    writer: &mut SpoolWriter,
    count: &mut u64,
    watch_tree: &mut impl FnMut(WatchChange, &Path, &mut SpoolWriter, &mut u64) -> std::io::Result<()>,
) -> std::io::Result<()> {
    if event.need_rescan() {
        let paths: Vec<Value> = roots.roots.iter().map(|path| path_json(path)).collect();
        spool_line(writer, &json!({"kind": "overflow", "paths": paths}))?;
        *count += 1;
        for root in &roots.roots {
            watch_tree(WatchChange::Remove, root, writer, count)?;
            watch_tree(WatchChange::Add, root, writer, count)?;
        }
        return Ok(());
    }
    let Some((mut change, is_dir)) = change_of(&event.kind) else {
        return Ok(());
    };
    let paired_rename = change == "renamed" && event.paths.len() == 2;
    if matches!(change, "removed" | "moved_from") || paired_rename {
        for path in event
            .paths
            .iter()
            .take(if paired_rename { 1 } else { event.paths.len() })
        {
            watch_tree(WatchChange::Remove, path, writer, count)?;
        }
    }
    let rename_is_dir = paired_rename
        && event
            .paths
            .iter()
            .any(|path| path.is_dir() && !path.is_symlink());
    let paths: Vec<_> = event
        .paths
        .iter()
        .filter(|path| {
            let directory = is_dir.unwrap_or_else(|| {
                rename_is_dir
                    || path.file_name().is_some_and(|name| {
                        roots
                            .skip
                            .iter()
                            .any(|skip| skip.as_bytes() == name.as_bytes())
                    }) && path.is_dir()
                        && !path.is_symlink()
            });
            roots.includes(path, directory)
        })
        .collect();
    if !event.paths.is_empty() && paths.is_empty() {
        return Ok(());
    }
    if paired_rename && paths.len() == 1 {
        change = if paths[0] == &event.paths[0] {
            "moved_from"
        } else {
            "moved_to"
        };
    }
    if matches!(change, "created" | "modified" | "attributes" | "written")
        && is_dir != Some(true)
        && let [path] = paths.as_slice()
        && sqlite_shared_memory(path)
    {
        return Ok(());
    }
    let captured_paths: Vec<Value> = paths.iter().map(|path| path_json(path)).collect();
    spool_line(
        writer,
        &json!({"kind": change, "paths": captured_paths, "is_dir": is_dir}),
    )?;
    *count += 1;
    if matches!(change, "created" | "moved_to" | "renamed")
        && let Some(path) = paths.last()
        && path.is_dir()
        && !path.is_symlink()
    {
        watch_tree(WatchChange::Add, path, writer, count)?;
    }
    Ok(())
}

sinex_model::payload_enum! {
    #[derive(Clone, Debug, PartialEq)]
    pub enum FileWatchEvent {
        Changed(FileChanged),
        Gap(sinex_model::event_types::capture::Gap),
    }
}

pub struct FileWatchParser;

fn split_path(value: Option<&Value>) -> (Option<String>, Option<String>) {
    match value {
        Some(Value::String(s)) => (Some(s.clone()), None),
        Some(Value::Object(o)) => (None, o.str("hex").map(str::to_owned)),
        _ => (None, None),
    }
}

impl StatelessParser for FileWatchParser {
    type Record<'a> = live_stream::Captured;
    type Payload = FileWatchEvent;

    fn parse(
        &self,
        record: &live_stream::Captured,

        _context: &sinex_source_core::RecordContext<'_>,
    ) -> Result<Vec<FileWatchEvent>, RecordError> {
        let received_at = record.received;
        let change: Map<String, Value> =
            serde_json::from_slice(&record.bytes).record("watch record is not JSON")?;
        let kind = change
            .str("kind")
            .record("watch record has no kind")?
            .to_owned();
        let paths = change.array("paths").cloned().unwrap_or_default();
        if kind == "overflow" {
            return Ok(vec![FileWatchEvent::Gap(
                sinex_model::event_types::capture::Gap {
                    stream: format!("file-watch:{}", Value::Array(paths)),
                    start: None,
                    end: None,
                    reason: "inotify_overflow".into(),
                    sequence: None,
                },
            )]);
        }
        let is_dir = change.bool("is_dir");
        let note = change.str("note").map(str::to_owned);
        let event = |path: Option<&Value>, to: Option<String>| {
            let (path, path_hex) = split_path(path);
            FileChanged {
                received_at,
                change: kind.clone(),
                path,
                path_hex,
                to,
                is_dir,
                note: note.clone(),
            }
        };
        let out = if kind == "renamed" && paths.len() == 2 {
            vec![event(paths.first(), split_path(paths.get(1)).0)]
        } else if paths.is_empty() {
            vec![event(None, None)]
        } else {
            paths.iter().map(|p| event(Some(p), None)).collect()
        };
        Ok(out.into_iter().map(FileWatchEvent::Changed).collect())
    }
}

pub const STREAM: live_stream::StreamInput = live_stream::StreamInput {
    kind: "inotify",
    locator: "file-watch",
};

/// `stage --parser file-watch SPOOL`: changes under the directories in the
/// `roots` option, outside `skip` directory names, `excluded_roots` and
/// the capture's own SPOOL.
pub const FORMAT: InputFormat = InputFormat {
    discovery: DiscoverySpec {
        captured_by: CapturedBy::Session,
        streams: &[CaptureStream {
            spool: "files",
            options: &[],
            capabilities: &["watch"],
        }],
        ..DiscoverySpec::DEFAULT
    },
    plan: Some(|i, s, _| Ok(sinex_source_core::binding::single(&SPEC, i, s))),
    reader: Some(|_, b| Ok(STREAM.reader(b))),
    capture: Some(|b, _context, stop| {
        let roots = Roots::from_settings(&b.settings)?;
        capture_until(&roots, &b.input, stop).map_err(|e| e.to_string())
    }),
    ..crate::sources::declare(
        "file-watch",
        || vec![&SPEC],
        |b| {
            Ok(SPEC.boxed({
                Roots::from_settings(&b.settings)?;
                Stateless(FileWatchParser)
            }))
        },
    )
};

#[cfg(test)]
mod tests;
