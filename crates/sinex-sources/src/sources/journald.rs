//! The systemd journal, on `LiveStream`. Capture runs `journalctl -o export`
//! (following, or once to the end) and spools every entry as it
//! arrives; journald rotates and vacuums its files, so the spool and then the
//! content store are what keep an entry. Archived journal files (a copied
//! `/var/log/journal`, a recovered machine's) are captured the same way from
//! their directory, each archive into its own spool.
//!
//! A capture restart resumes after the last journal cursor already in the
//! spool (`--after-cursor`), so the spool holds each entry once even across
//! restarts. When the reader has already removed every segment holding an
//! entry, the cursor comes from the spool's resume file, which capture
//! rewrites after each sync with the last entry then synced to disk. An overlap
//! that still happens (a cursor from a vacuumed journal) is harmless, because
//! the cursor is the entry's equivalence key and a second reading is a
//! repeat.
//!
//! Every entry is kept, including Sinex's own log lines and PostgreSQL's
//! connection noise: those are journal entries like any other. Entries Sinex
//! itself wrote are marked (`from_sinex`), so figures about the machine leave
//! Sinex's own activity out.
//!
//! systemd and logind describe state changes in entries with a known
//! `MESSAGE_ID`; such an entry is also read as the change it records (a unit
//! started or stopped, a boot, sleep, a shutdown), keyed by the same cursor.
//! Only entries the expected program wrote count: `_COMM` is set by journald,
//! so another program cannot fake one.
//!
//! A run's end has several records and a journal may hold any subset of
//! them. A user's manager logs "unit succeeded" at debug level, which a
//! journal does not normally store, so for a user unit that exits on its own
//! the only end record is the one systemd writes with what the run consumed,
//! and it writes that at a stored level only when the run consumed a
//! notable amount. A run that left none of these records has no end in the
//! journal, and none is made up for it.
//!
//! `journal-json` reads unwrapped `journalctl -o json --all` exports through
//! the export driver. Both formats use the same entry and state readings;
//! export bytes remain unchanged and need no capture envelope.
//!
//! `machine.journald-export` reads finite `journalctl -o json --all` exports,
//! staged with `--parser journal-json` or found under an input root's
//! `journal-json` directory: one complete entry per line, a final unterminated
//! line read at EOF, producing the same readings as live capture.
use serde_json::{Map, Value};
use sinex_model::event_types::machine::JournalEntry;
use sinex_model::event_types::system::{
    BootStarted, ShutdownStarted, SleepEnded, SleepStarted, UnitReloaded, UnitStarted, UnitStopped,
};
use sinex_model::{Class, InputRef, Timestamp};
use sinex_source_core::RecordError;
use sinex_source_core::RecordResult;
use sinex_source_core::discovery::{
    CaptureOption, CaptureStream, CaptureValue, CapturedBy, DiscoverySpec, Location,
};
use sinex_source_core::drivers::live_stream::{self, LiveStream, Rotation, SpoolWriter};
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{Stateless, StatelessParser};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

pub const SPEC: SourceSpec = SourceSpec {
    name: "machine.journald",
    intake: Intake::Input(Shape::LiveStream),
    expect: Expectation::continuous_hours(1),
    purpose: "machine timeline, service health, unit and boot intervals, and recall",
    parser: "journald-json",
    parser_version: 6,
    event_types: &[
        "journal.entry",
        "capture.gap",
        "unit.started",
        "unit.stopped",
        "unit.reloaded",
        "boot.started",
        "sleep.started",
        "sleep.ended",
        "shutdown.started",
    ],
    framer: sinex_source_core::Framer::LINES,
    // Journal messages carry command lines, paths and sometimes secrets.
    ..SourceSpec::of_class(Class::Guarded)
};

sinex_model::payload_enum! {
    #[derive(Clone, Debug, PartialEq)]
    pub enum JournalReading {
        Entry(JournalEntry),
        UnitStarted(UnitStarted),
        UnitStopped(UnitStopped),
        UnitReloaded(UnitReloaded),
        BootStarted(BootStarted),
        SleepStarted(SleepStarted),
        SleepEnded(SleepEnded),
        ShutdownStarted(ShutdownStarted),
    }
}

pub struct JournaldParser;

/// A journal field as text. `journalctl -o json` writes a field that is not
/// printable UTF-8 as an array of byte values, and a field that occurs more
/// than once as an array of its values; the first value is used.
fn text(value: &Value) -> Option<String> {
    match value {
        Value::String(s) => Some(s.clone()),
        Value::Array(items) if items.iter().all(Value::is_u64) => {
            let bytes: Option<Vec<u8>> = items
                .iter()
                .map(|b| b.as_u64().and_then(|b| u8::try_from(b).ok()))
                .collect();
            bytes
                .and_then(|b| String::from_utf8(b).ok())
                .filter(|s| !s.contains('\0'))
        }
        Value::Array(items) => items.first().and_then(text),
        _ => None,
    }
}

/// Units Sinex runs, as the NixOS module names them: the daemon, its
/// `sinex-*` services (captures, NATS, database setup, dumps) and
/// the session service.
fn sinex_unit(unit: &str) -> bool {
    unit == "sinexd.service" || (unit.starts_with("sinex-") && unit.ends_with(".service"))
}

/// systemd's catalog IDs for the entries read as state changes.
mod message {
    pub(super) const START_DONE: &str = "39f53479d3a045ac8e11786248231fbf";
    pub(super) const START_FAILED: &str = "be02cf6855d2428ba40df7e9d022f03d";
    pub(super) const STOP_DONE: &str = "9d1aaa27d60140bd96365438aad20286";
    pub(super) const RELOAD_DONE: &str = "7b05ebc668384222baa8881179cfda54";
    pub(super) const UNIT_SUCCEEDED: &str = "7ad2d189f7e94e70a38c781354912448";
    pub(super) const UNIT_FAILED: &str = "d9b373ed55a64feb8242e02dbe79a49c";
    /// Written once, when a run becomes inactive or failed.
    pub(super) const UNIT_RESOURCES: &str = "ae8f7b866b0347b9af31fe1c80b127c0";
    pub(super) const STARTUP_FINISHED: &str = "b07a249cd024414a82dd00cd181378ff";
    pub(super) const SLEEP_START: &str = "6bbd95ee977941e497c48be27c254128";
    pub(super) const SLEEP_STOP: &str = "8811e6df2a8e40f58a94cea26f8ebf14";
    pub(super) const SHUTDOWN: &str = "98268866d1d54a499c4e98921d93bc40";
}

/// The state change an entry records, if it is one systemd or logind wrote.
fn state_change(entry: &JournalEntry) -> Option<JournalReading> {
    let field = |name: &str| entry.fields.get(name).and_then(text);
    let id = field("MESSAGE_ID")?;
    let program = entry.command.as_deref();
    let cursor = entry.cursor.clone();
    let logged_at = entry.logged_at;
    let unit_change = || {
        if program != Some("systemd") {
            return None;
        }
        let (unit, manager, invocation_id) = match (field("UNIT"), field("USER_UNIT")) {
            (Some(unit), _) => (unit, "system", field("INVOCATION_ID")),
            (None, Some(unit)) => (unit, "user", field("USER_INVOCATION_ID")),
            (None, None) => return None,
        };
        Some((unit, manager.to_owned(), invocation_id))
    };
    let stopped = |outcome: &str, result: Option<String>| {
        let (unit, manager, invocation_id) = unit_change()?;
        Some(JournalReading::UnitStopped(UnitStopped {
            host: entry.hostname.clone(),
            boot_id: entry.boot_id.clone(),

            cursor: cursor.clone(),
            logged_at,
            unit,
            manager,
            uid: entry.uid,
            invocation_id,
            outcome: outcome.to_owned(),
            result,
        }))
    };
    match id.as_str() {
        message::START_DONE => {
            let (unit, manager, invocation_id) = unit_change()?;
            Some(JournalReading::UnitStarted(UnitStarted {
                host: entry.hostname.clone(),
                boot_id: entry.boot_id.clone(),

                cursor,
                logged_at,
                unit,
                manager,
                uid: entry.uid,
                invocation_id,
                job: field("JOB_TYPE"),
            }))
        }
        message::START_FAILED => stopped("start_failed", field("JOB_RESULT")),
        message::STOP_DONE => stopped("stopped", field("JOB_RESULT")),
        message::UNIT_SUCCEEDED => stopped("succeeded", None),
        message::UNIT_FAILED => stopped("failed", field("UNIT_RESULT")),
        message::UNIT_RESOURCES => stopped("ended", None),
        message::RELOAD_DONE => {
            let (unit, manager, invocation_id) = unit_change()?;
            Some(JournalReading::UnitReloaded(UnitReloaded {
                cursor,
                logged_at,
                unit,
                manager,
                uid: entry.uid,
                invocation_id,
                result: field("JOB_RESULT"),
            }))
        }
        // The user manager writes its own "startup finished" with another
        // ID; this one is the system manager's (PID 1).
        message::STARTUP_FINISHED if program == Some("systemd") && entry.pid == Some(1) => {
            let micros = |name: &str| field(name).and_then(|v| v.parse::<i64>().ok());
            let (kernel_us, initrd_us, userspace_us) = (
                micros("KERNEL_USEC"),
                micros("INITRD_USEC"),
                micros("USERSPACE_USEC"),
            );
            // Without an initrd systemd leaves INITRD_USEC out; a missing
            // kernel or userspace phase leaves the start unknown.
            let started_at = match (logged_at, kernel_us, userspace_us) {
                (Some(at), Some(kernel), Some(userspace)) => {
                    let total = kernel + initrd_us.unwrap_or(0) + userspace;
                    Timestamp::from_unix_ns(at.unix_ns() - i128::from(total) * 1_000).ok()
                }
                _ => None,
            };
            Some(JournalReading::BootStarted(BootStarted {
                host: entry.hostname.clone(),

                boot_id: entry.boot_id.clone()?,
                started_at,
                finished_at: logged_at,
                kernel_us,
                initrd_us,
                userspace_us,
                cursor,
            }))
        }
        message::SLEEP_START if program == Some("systemd-sleep") => {
            Some(JournalReading::SleepStarted(SleepStarted {
                host: entry.hostname.clone(),
                boot_id: entry.boot_id.clone(),

                cursor,
                logged_at,
                state: field("SLEEP"),
            }))
        }
        message::SLEEP_STOP if program == Some("systemd-sleep") => {
            Some(JournalReading::SleepEnded(SleepEnded {
                host: entry.hostname.clone(),
                boot_id: entry.boot_id.clone(),

                cursor,
                logged_at,
                state: field("SLEEP"),
            }))
        }
        message::SHUTDOWN if program == Some("systemd-logind") => {
            Some(JournalReading::ShutdownStarted(ShutdownStarted {
                host: entry.hostname.clone(),
                boot_id: entry.boot_id.clone(),

                cursor,
                logged_at,
                kind: field("SHUTDOWN"),
            }))
        }
        _ => None,
    }
}

/// Read one systemd journal export entry, including its terminating blank
/// line. Only field headers are line-oriented. In particular a binary value
/// may contain two consecutive newlines or what looks like another cursor.
fn read_export(
    input: &mut impl BufRead,
    raw: &mut Vec<u8>,
    mut visit: impl FnMut(&str, &[u8]),
) -> io::Result<bool> {
    let truncated = || io::Error::new(io::ErrorKind::UnexpectedEof, "incomplete journal entry");
    loop {
        let start = raw.len();
        if input.read_until(b'\n', raw)? == 0 && start == 0 {
            return Ok(false);
        }
        let header = raw[start..].strip_suffix(b"\n").ok_or_else(truncated)?;
        if header.is_empty() {
            return Ok(true);
        }
        let (end, value) = if let Some(eq) = header.iter().position(|&b| b == b'=') {
            (start + eq, &header[eq + 1..])
        } else {
            let end = raw.len() - 1;
            let mut size = [0; 8];
            input.read_exact(&mut size)?;
            raw.extend_from_slice(&size);
            let len = u64::from_le_bytes(size);
            let data = raw.len();
            // Read only available bytes rather than allocating a declared size.
            let mut field = input.by_ref().take(len);
            field.read_to_end(raw)?;
            if field.limit() != 0 {
                return Err(truncated());
            }
            let mut separator = [0];
            input.read_exact(&mut separator)?;
            if separator != *b"\n" {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "missing journal field separator",
                ));
            }
            raw.push(b'\n');
            (end, &raw[data..raw.len() - 1])
        };
        let name = std::str::from_utf8(&raw[start..end])
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        visit(name, value);
    }
}

fn repeated(value: &Value) -> bool {
    matches!(value, Value::Array(values) if !values.iter().all(Value::is_u64))
}

/// systemd's JSON view allows LF and TAB, but rejects other control
/// characters and Unicode noncharacters. Export uses length framing even
/// for printable text containing a newline.
fn printable(c: char) -> bool {
    matches!(c, '\n' | '\t')
        || (!c.is_control()
            && !matches!(c, '\u{fdd0}'..='\u{fdef}')
            && (c as u32 & 0xfffe) != 0xfffe)
}

fn export_fields(mut bytes: &[u8]) -> Result<Map<String, Value>, RecordError> {
    use serde_json::map::Entry;
    let mut fields = Map::new();
    let found = read_export(&mut bytes, &mut Vec::new(), |name, data| {
        let value = match std::str::from_utf8(data) {
            Ok(text) if text.chars().all(printable) => Value::String(text.to_owned()),
            _ => Value::Array(data.iter().copied().map(Value::from).collect()),
        };
        match fields.entry(name) {
            Entry::Vacant(slot) => {
                slot.insert(value);
            }
            Entry::Occupied(mut slot) => {
                let prior = slot.get_mut();
                if !repeated(prior) {
                    *prior = Value::Array(vec![prior.take()]);
                }
                prior.as_array_mut().unwrap().push(value);
            }
        }
    })
    .record("invalid journal export")?;
    if !found || !bytes.is_empty() {
        return Err(RecordError::new("expected a single journal entry"));
    }
    Ok(fields)
}

impl StatelessParser for JournaldParser {
    type Record<'a> = live_stream::Captured;
    type Payload = JournalReading;

    fn parse(
        &self,
        record: &live_stream::Captured,
        _: &sinex_source_core::RecordContext<'_>,
    ) -> Result<Vec<JournalReading>, RecordError> {
        // Historical captures contain the journal's JSON output.
        let bytes = record.bytes.as_slice();
        if bytes.trim_ascii_start().starts_with(b"{") || bytes.trim_ascii().is_empty() {
            read_json(bytes)
        } else {
            read_entry(export_fields(bytes)?)
        }
    }
}

fn read_json(line: &[u8]) -> Result<Vec<JournalReading>, RecordError> {
    if line.iter().all(u8::is_ascii_whitespace) {
        return Ok(vec![]);
    }
    read_entry(serde_json::from_slice(line).record("journal entry is not a JSON object")?)
}

fn read_entry(mut fields: Map<String, Value>) -> Result<Vec<JournalReading>, RecordError> {
    let cursor = match fields.remove("__CURSOR") {
        Some(Value::String(c)) if !c.is_empty() => c,
        _ => return Err(RecordError::new("journal entry has no __CURSOR")),
    };
    let mut take = |name: &str| -> Option<String> {
        let value = fields.get(name)?;
        let decoded = text(value)?;
        // A typed slot can project only the first of several values.
        if !repeated(value) {
            fields.remove(name);
        }
        Some(decoded)
    };
    let logged_at = take("__REALTIME_TIMESTAMP")
        .and_then(|us| us.parse::<i128>().ok())
        .and_then(|us| Timestamp::from_unix_ns(us.checked_mul(1_000)?).ok());
    let unit = take("_SYSTEMD_UNIT");
    let user_unit = take("_SYSTEMD_USER_UNIT");
    let from_sinex =
        unit.as_deref().is_some_and(sinex_unit) || user_unit.as_deref().is_some_and(sinex_unit);
    let entry = JournalEntry {
        cursor,
        logged_at,
        boot_id: take("_BOOT_ID"),
        hostname: take("_HOSTNAME"),
        message: take("MESSAGE"),
        priority: take("PRIORITY").and_then(|p| p.parse().ok()),
        unit,
        user_unit,
        identifier: take("SYSLOG_IDENTIFIER"),
        pid: take("_PID").and_then(|p| p.parse().ok()),
        uid: take("_UID").and_then(|u| u.parse().ok()),
        command: take("_COMM"),
        transport: take("_TRANSPORT"),
        from_sinex,
        fields,
    };
    let change = state_change(&entry);
    let mut out = vec![JournalReading::Entry(entry)];
    out.extend(change);
    Ok(out)
}

#[cfg(feature = "full")]
pub const EXPORT_SPEC: SourceSpec = SourceSpec {
    name: "machine.journald-export",
    intake: Intake::Input(Shape::ExportArchive),
    expect: Expectation::Export,
    parser: "journald-json-export",
    framer: sinex_source_core::Framer::export(
        frame_export,
        sinex_source_core::drivers::export_archive::Framing::Lines,
    ),
    purpose: SPEC.purpose,
    event_types: SPEC.event_types,
    parser_version: SPEC.parser_version,
    ..SourceSpec::of_class(SPEC.class)
};

#[cfg(feature = "full")]
fn frame_export(bytes: &[u8]) -> (Vec<(usize, usize)>, usize) {
    sinex_source_core::drivers::export_archive::Framing::Lines.frame(bytes, true)
}

#[cfg(feature = "full")]
pub struct JournalExportParser;

#[cfg(feature = "full")]
impl StatelessParser for JournalExportParser {
    type Record<'a> = &'a [u8];
    type Payload = JournalReading;
    // Blank export lines are material-only records and count toward the cut.
    const READS_BLANK_RECORDS: bool = true;

    fn parse(
        &self,
        record: &&[u8],
        _: &sinex_source_core::RecordContext<'_>,
    ) -> Result<Vec<JournalReading>, RecordError> {
        read_json(record)
    }
}

#[cfg(feature = "full")]
super::input_format! {
    /// Raw JSON-lines exports, including a final record without a newline.
    pub EXPORT_FORMAT = "journal-json" {
    specs: [EXPORT_SPEC],
    parser: |_b| Stateless(JournalExportParser),
    discovery: DiscoverySpec::system(&[Location::new("input", "journal-json")]),
    plan: |input, settings| {
        sinex_source_core::binding::per_file(
            &EXPORT_SPEC,
            input,
            settings,
            true,
            sinex_source_core::binding::any,
        )
    },
    reader: |binding| {
        Ok(sinex_source_core::binding::shared(
            sinex_source_core::drivers::export_archive::ExportArchive {
                path: binding.input.clone(),
                host: binding.settings.host.clone(),
                select: |_| true,
                framing: sinex_source_core::drivers::export_archive::Framing::Lines,
                part_bytes: sinex_source_core::drivers::export_archive::PART_BYTES,
            },
        ))
    },
} }

/// The spool reader of the live journal, or of the archive in `directory`.
pub fn driver(spool: PathBuf, host: String, directory: Option<&str>) -> LiveStream {
    LiveStream::new(
        spool,
        InputRef {
            kind: "journal".into(),
            locator: match directory {
                Some(directory) => format!("journald:{directory}"),
                None => "journald:system".into(),
            },
            host,
        },
    )
}

/// The spool's resume file: the cursor of the last entry synced to disk in the
/// spool, rewritten after each sync.
const RESUME_FILE: &str = "resume-cursor";

/// The cursor to resume after: the last complete entry in the spool, or, when
/// no segment holds one any more, the resume file's.
fn resume_cursor(spool: &Path) -> std::io::Result<Option<String>> {
    if !spool.try_exists()? {
        return Ok(None);
    }
    if let Some(cursor) = last_spooled_cursor(spool)? {
        return Ok(Some(cursor));
    }
    match std::fs::read_to_string(spool.join(RESUME_FILE)) {
        Ok(text) => Ok(Some(text.trim_end().to_owned()).filter(|c| !c.is_empty())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// Record `cursor` as the last entry synced to disk: a whole new file renamed over
/// the old, so a crash leaves one or the other.
fn save_resume_cursor(spool: &Path, cursor: &str) -> std::io::Result<()> {
    let temporary = spool.join(format!("{RESUME_FILE}.tmp"));
    std::fs::write(&temporary, cursor.as_bytes())?;
    sinex_transport::durable::place(&temporary, &spool.join(RESUME_FILE))
}

/// The cursor of the last complete entry in the spool's segments.
fn last_spooled_cursor(spool: &Path) -> std::io::Result<Option<String>> {
    for index in live_stream::segments(spool)?.into_iter().rev() {
        let path = spool.join(format!("{index:012}.ndjson"));
        if !path.try_exists()? {
            for record in live_stream::segment_records(spool, index)?.rev() {
                if let Some(cursor) = entry_cursor(&record?.bytes)? {
                    return Ok(Some(cursor));
                }
            }
            continue;
        }
        let mut file = std::fs::File::open(&path)?;
        let len = file.metadata()?.len();
        // Read backwards in growing windows until a complete line is found.
        let mut window = 64 * 1024u64;
        loop {
            let from = len.saturating_sub(window);
            file.seek(SeekFrom::Start(from))?;
            let mut buf = Vec::new();
            (&mut file).take(len - from).read_to_end(&mut buf)?;
            let complete = match buf.iter().rposition(|b| *b == b'\n') {
                Some(end) => &buf[..end],
                None if from == 0 => break,
                None => {
                    window *= 4;
                    continue;
                }
            };
            let start = complete
                .iter()
                .rposition(|b| *b == b'\n')
                .map_or(0, |p| p + 1);
            if start == 0 && from > 0 {
                window *= 4;
                continue;
            }
            use sinex_source_core::RecordShape;
            if let Ok(record) = live_stream::Captured::decode(&complete[start..])
                && let Some(cursor) = json_cursor(&record.bytes)
            {
                return Ok(Some(cursor));
            }
            break;
        }
    }
    Ok(None)
}

fn entry_cursor(mut entry: &[u8]) -> io::Result<Option<String>> {
    let mut cursor = None;
    read_export(&mut entry, &mut Vec::new(), |name, value| {
        if name == "__CURSOR" && !value.is_empty() {
            cursor = std::str::from_utf8(value).ok().map(str::to_owned);
        }
    })?;
    Ok(cursor)
}

fn json_cursor(line: &[u8]) -> Option<String> {
    #[derive(serde::Deserialize)]
    struct Cursor {
        #[serde(rename = "__CURSOR")]
        cursor: String,
    }
    serde_json::from_slice::<Cursor>(line)
        .ok()
        .map(|c| c.cursor)
        .filter(|c| !c.is_empty())
}

/// What one capture reads. Dates use journalctl's own timestamp syntax.
#[derive(Clone, Debug, Default, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CaptureSettings {
    /// Archived journal files in this directory, instead of the live journal.
    pub directory: Option<String>,
    /// Where a first capture (with no cursor to resume after) starts. None
    /// reads the available journal; a saved cursor always takes precedence.
    pub since: Option<String>,
    /// The final timestamp of a finite capture, including after a restart.
    pub until: Option<String>,
    /// Keep following new entries; incompatible with a finite `until`.
    pub follow: bool,
}

impl CaptureSettings {
    fn of(settings: &sinex_source_core::binding::Settings) -> Result<Self, String> {
        let options = if settings.options.is_null() {
            Self::default()
        } else {
            serde_json::from_value(settings.options.clone())
                .map_err(|error| format!("journald options: {error}"))?
        };
        options.validate()?;
        Ok(options)
    }

    fn validate(&self) -> Result<(), String> {
        if self.until.is_some() && self.follow {
            return Err("journald until requires follow=false for a finite capture".into());
        }
        if self
            .directory
            .as_ref()
            .is_some_and(|path| !Path::new(path).is_absolute())
        {
            return Err("journald directory must be an absolute path".into());
        }
        for (name, value) in [("since", &self.since), ("until", &self.until)] {
            if value.as_ref().is_some_and(|value| value.trim().is_empty()) {
                return Err(format!("journald {name} must not be empty"));
            }
        }
        Ok(())
    }
}

/// Run `journalctl` into the spool until it ends or capture stops. Returns
/// the number of entries captured.
pub fn capture(
    spool: &Path,
    settings: CaptureSettings,
    stop: &sinex_source_core::capture::CaptureStop,
) -> std::io::Result<u64> {
    settings.validate().map_err(std::io::Error::other)?;
    let mut command = Command::new("journalctl");
    command.args(["--output=export", "--all", "--no-pager", "--quiet"]);
    if let Some(directory) = &settings.directory {
        command.arg(format!("--directory={directory}"));
    }
    match resume_cursor(spool)? {
        Some(cursor) => {
            command.arg(format!("--after-cursor={cursor}"));
        }
        None => {
            if let Some(since) = &settings.since {
                command.arg(format!("--since={since}"));
            }
        }
    }
    if let Some(until) = &settings.until {
        command.arg(format!("--until={until}"));
    }
    if settings.follow {
        command.args(["--follow", "--lines=all"]);
    }
    command.stdout(Stdio::piped());
    let Some(mut child) = stop.spawn(&mut command)? else {
        return Ok(0);
    };
    let stdout = child.stdout().expect("piped stdout");
    let mut writer = SpoolWriter::open(spool, Rotation::default())?;
    let count = spool_entries(
        BufReader::with_capacity(1 << 20, stdout),
        &mut writer,
        spool,
        Duration::from_secs(1),
    )?;
    let status = child.wait()?;
    if !status.success() && !stop.stopped() {
        return Err(std::io::Error::other(format!(
            "journalctl exited with {status}"
        )));
    }
    Ok(count)
}

/// Copy entries into the spool, syncing at least every `sync_every` and then
/// recording the last synced entry's cursor in the resume file.
fn spool_entries(
    reader: impl live_stream::CaptureInput,
    writer: &mut SpoolWriter,
    spool: &Path,
    sync_every: Duration,
) -> std::io::Result<u64> {
    live_stream::capture_records(
        reader,
        writer,
        sync_every,
        |mut reader, raw| read_export(&mut reader, raw, |_, _| {}),
        |raw| {
            if let Some(cursor) = entry_cursor(raw)? {
                save_resume_cursor(spool, &cursor)?;
            }
            Ok(())
        },
    )
}

super::input_format! {
    /// `stage --parser journald SPOOL`: the journal, captured into SPOOL. Options:
    /// `directory` (archived journal files to read instead of the live journal),
    /// `since` (where a first capture starts, a `journalctl --since` expression;
    /// the whole journal otherwise), `until` (the final journal timestamp of
    /// a finite capture) and `follow` (must be false with `until`).
    pub FORMAT = "journald" {
    specs: [SPEC],
    parser: |b| {
        CaptureSettings::of(&b.settings)?;
        Stateless(JournaldParser)
    },
    discovery: DiscoverySpec {
        captured_by: CapturedBy::System,
        locations: &[Location::new("spool", "journald")],
        capabilities: &["journalctl"],
        streams: &[CaptureStream {
            spool: "journald",
            options: &[CaptureOption { name: "follow", value: CaptureValue::Boolean(true) }],
            capabilities: &[],
        }],
        ..DiscoverySpec::DEFAULT
    },
    plan: |input, settings| {
        CaptureSettings::of(settings)?;
        Ok(sinex_source_core::binding::single(&SPEC, input, settings))
    },
    reader: |b| {
        let settings = CaptureSettings::of(&b.settings)?;
        Ok(sinex_source_core::binding::polled(driver(
            b.input.clone(),
            b.settings.host.clone(),
            settings.directory.as_deref(),
        )))
    },
    capture: |b, _context, stop| {
        capture(&b.input, CaptureSettings::of(&b.settings)?, stop).map_err(|e| e.to_string())
    },
    catches_up: true,
} }

#[cfg(test)]
mod tests;
