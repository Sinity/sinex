//! Producers inside the session that cannot speak NATS themselves (a Neovim
//! plugin, a kitty watcher) write one JSON object per line to a Unix socket
//! `sinex-session` listens on. Capture spools each nonempty line as received, on
//! `LiveStream`, and `sinex-session run` produces the spool over the NATS
//! ingress like every other session source. The integrations are in
//! `integrations/neovim` and `integrations/kitty`.
//!
//! A line names its producer in `source` (`neovim`, `kitty`) and its
//! happening in `event`; the rest are fields of that producer. kitty's
//! `scrollback` lines carry a window's new scrollback lines and become
//! `scrollback.captured`, the type the lake's snapshots have; its other
//! lines are `terminal.reported`, a `cmd_end` with the command's output.
//! The shell integration (`integrations/shell`, sent by `sinex-session
//! report-command`) writes one `shell` line per finished command execution,
//! which becomes `command.reported`.
use crate::sources::terminal_text::strip_escapes;
use serde_json::{Map, Value};
use sinex_model::event_types::CommandReported;
use sinex_model::event_types::machine::ScrollbackCaptured;
use sinex_model::event_types::session::{EditorReport, TerminalReport};
use sinex_model::event_types::work::{GitIdentity, TerminalIdentity};
use sinex_model::{Class, Timestamp};
use sinex_source_core::InputFormat;
use sinex_source_core::RecordError;
use sinex_source_core::RecordResult;
use sinex_source_core::discovery::{CaptureStream, CapturedBy, DiscoveryContext, DiscoverySpec};
use sinex_source_core::drivers::live_stream::{self, Rotation, SpoolWriter};
use sinex_source_core::registry::{Expectation, Intake, Shape, SourceSpec};
use sinex_source_core::{DrainInput, DrainOutput, Drainer, Source, Stateless, StatelessParser};
use std::io::{BufRead, BufReader};
use std::net::Shutdown;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub const SPEC: SourceSpec = SourceSpec {
    name: "session.integrations",
    intake: Intake::Input(Shape::LiveStream),
    expect: Expectation::continuous_days(2),
    purpose: "recall: files edited, commands run in the terminal and what they printed",
    parser: "session-socket",
    parser_version: 9,
    event_types: &[
        "editor.reported",
        "terminal.reported",
        "scrollback.captured",
        "command.reported",
        "capture.gap",
    ],
    framer: sinex_source_core::Framer::LINES,
    // Paths, command lines and terminal output.
    ..SourceSpec::of_class(Class::Guarded)
};

sinex_model::payload_enum! {
    #[derive(Clone, Debug, PartialEq)]
    pub enum Produced {
        Editor(EditorReport),
        Terminal(TerminalReport),
        Scrollback(ScrollbackCaptured),
        Command(CommandReported),
        Gap(sinex_model::event_types::capture::Gap),
    }
}

struct Profile {
    socket_variable: &'static str,
    socket_name: &'static str,
    kinds: &'static [&'static str],
}

impl Profile {
    fn select(context: &DiscoveryContext) -> Self {
        if context
            .environment
            .get("SINEX_EXECUTION_CAPTURE")
            .is_some_and(|mode| mode == "1")
        {
            Self {
                socket_variable: "SINEX_EXECUTION_SOCKET",
                socket_name: "executions.sock",
                kinds: &["terminal.reported", "command.reported", "capture.gap"],
            }
        } else {
            Self {
                socket_variable: "SINEX_SESSION_SOCKET",
                socket_name: "session.sock",
                kinds: SPEC.event_types,
            }
        }
    }

    fn path(&self, context: &DiscoveryContext) -> Option<PathBuf> {
        context
            .environment
            .get(self.socket_variable)
            .map(PathBuf::from)
            .or_else(|| {
                context
                    .runtime_dir
                    .as_ref()
                    .map(|root| root.join("sinex").join(self.socket_name))
            })
    }
}

/// Socket used by the configured integration capture profile.
pub fn default_path(context: &DiscoveryContext) -> Option<PathBuf> {
    Profile::select(context).path(context)
}

/// Keep pending reports across reboots when the host supplies private session
/// state. An explicit socket selects its own queue, isolated from other profiles.
pub fn pending_path(context: &DiscoveryContext) -> Option<PathBuf> {
    let profile = Profile::select(context);
    if !context.environment.contains_key(profile.socket_variable)
        && let Some(state) = context
            .environment
            .get("SINEX_CAPTURE_STATE")
            .filter(|s| !s.is_empty())
    {
        return Some(
            Path::new(state)
                .join(profile.socket_name)
                .with_extension("pending"),
        );
    }
    profile
        .path(context)
        .map(|path| path.with_extension("pending"))
}

struct SessionSocket(Stateless<SessionSocketParser>);

impl Source for SessionSocket {
    fn spec(&self) -> &SourceSpec {
        &SPEC
    }

    fn publication_kinds(&self, context: &DiscoveryContext) -> &[&'static str] {
        Profile::select(context).kinds
    }

    fn drainer<'a>(
        &'a self,
        input: DrainInput<'a>,
    ) -> Result<Box<dyn Iterator<Item = Result<DrainOutput, RecordError>> + Send + 'a>, RecordError>
    {
        Ok(Box::new(Drainer::new(&self.0, input)?))
    }
}

/// Listen on `socket` and spool every line any connection writes, until
/// `seconds` pass (forever otherwise). Stopping closes reception on accepted
/// connections and drains their queued bytes before returning the lines captured.
pub fn capture(
    clock: sinex_source_core::Clock,
    socket: &Path,
    spool: &Path,
    seconds: Option<Duration>,
) -> std::io::Result<u64> {
    capture_until(
        socket,
        &socket.with_extension("pending"),
        spool,
        &sinex_source_core::capture::CaptureStop::new(clock, seconds),
    )
}

fn capture_until(
    socket: &Path,
    pending: &Path,
    spool: &Path,
    stop: &sinex_source_core::capture::CaptureStop,
) -> std::io::Result<u64> {
    if let Some(dir) = socket.parent() {
        std::fs::create_dir_all(dir)?;
    }
    // A socket left by a previous run is stale: nothing listens on it.
    if let Err(e) = std::fs::remove_file(socket)
        && e.kind() != std::io::ErrorKind::NotFound
    {
        return Err(e);
    }
    let listener = UnixListener::bind(socket)?;
    let result = (|| {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(socket, std::fs::Permissions::from_mode(0o600))?;
        let mut writer = SpoolWriter::open_unwatched(stop.clock(), spool, Rotation::default())?;
        writer.watching()?;
        let writer = Arc::new(Mutex::new(writer));
        // Consume reports queued before the host configured persistent state.
        let previous = socket.with_extension("pending");
        let inherited = if previous != pending {
            drain_reports(&previous, &writer)?
        } else {
            0
        };
        capture_connections(listener, writer, pending, || stop.stopped()).map(|n| inherited + n)
    })();
    let cleanup = std::fs::remove_file(socket);
    match result {
        Ok(count) => cleanup.map(|()| count),
        Err(error) => Err(error),
    }
}

const ACCEPT_BATCH: usize = 32;

/// How long a received line may sit in the spool before it is synced. Lines
/// are written to the spool as they arrive; syncing them in groups, like every
/// other live stream, keeps a burst of reports from costing one sync each. A
/// host crash can lose at most this window of reports, which nothing upstream
/// keeps either.
const SYNC_EVERY: Duration = Duration::from_secs(1);

fn capture_connections(
    listener: UnixListener,
    writer: Arc<Mutex<SpoolWriter>>,
    pending: &Path,
    mut stop: impl FnMut() -> bool,
) -> std::io::Result<u64> {
    listener.set_nonblocking(true)?;
    let mut handlers = Vec::new();
    let mut count = 0;
    let mut last_sync = Instant::now();
    let mut failure = None;
    loop {
        match drain_reports(pending, &writer) {
            Ok(lines) => count += lines,
            Err(error) => {
                failure = Some(error);
                break;
            }
        }
        // Check stop between bounded batches even when new clients keep
        // the accept queue populated. Only accepted readers are drained.
        for _ in 0..ACCEPT_BATCH {
            match listener.accept() {
                Ok((stream, _)) => {
                    let stop = match stream.try_clone() {
                        Ok(stop) => stop,
                        Err(error) => {
                            failure = Some(error);
                            break;
                        }
                    };
                    let writer = writer.clone();
                    match std::thread::Builder::new()
                        .spawn(move || capture_connection(stream, &writer))
                    {
                        Ok(handler) => handlers.push((stop, handler)),
                        Err(error) => {
                            failure = Some(error);
                            break;
                        }
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(error) => {
                    failure = Some(error);
                    break;
                }
            }
        }
        let mut i = 0;
        while i < handlers.len() {
            if handlers[i].1.is_finished() {
                let (_, handler) = handlers.swap_remove(i);
                match join_connection(handler) {
                    Ok(lines) => count += lines,
                    Err(error) => {
                        failure.get_or_insert(error);
                    }
                }
            } else {
                i += 1;
            }
        }
        if last_sync.elapsed() >= SYNC_EVERY {
            if let Err(error) = writer
                .lock()
                .map_err(|e| std::io::Error::other(format!("spool lock poisoned: {e}")))
                .and_then(|mut writer| writer.sync())
            {
                failure.get_or_insert(error);
            }
            last_sync = Instant::now();
        }
        if failure.is_some() || stop() {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    drop(listener);
    // Shut down reception before joining: queued bytes remain readable up
    // to EOF, while idle peers wake and future writes cannot extend the drain.
    for (stop, _) in &handlers {
        if let Err(error) = stop.shutdown(Shutdown::Read)
            && error.kind() != std::io::ErrorKind::NotConnected
        {
            failure.get_or_insert(error);
        }
    }
    for (_, handler) in handlers {
        match join_connection(handler) {
            Ok(lines) => count += lines,
            Err(error) => {
                failure.get_or_insert(error);
            }
        }
    }
    if let Some(error) = failure {
        return Err(error);
    }
    writer
        .lock()
        .map_err(|e| std::io::Error::other(format!("spool lock poisoned: {e}")))?
        .sync()?;
    Ok(count)
}

fn join_connection(handler: std::thread::JoinHandle<std::io::Result<u64>>) -> std::io::Result<u64> {
    // Panic payloads may contain private session text.
    match handler.join() {
        Ok(result) => result,
        Err(_) => Err(std::io::Error::other("integration socket reader panicked")),
    }
}

fn capture_connection(stream: UnixStream, writer: &Mutex<SpoolWriter>) -> std::io::Result<u64> {
    stream.set_nonblocking(false)?;
    let mut reader = BufReader::new(stream);
    let mut line = Vec::new();
    let mut count = 0;
    loop {
        let ended = match reader.read_until(b'\n', &mut line) {
            Ok(0) => true,
            Ok(_) => false,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        };
        if !line.is_empty() && line != b"\n" {
            let mut writer = writer
                .lock()
                .map_err(|e| std::io::Error::other(format!("spool lock poisoned: {e}")))?;
            let at = writer.now();
            writer.append(at, &line)?;
            count += 1;
        }
        line.clear();
        if ended {
            return Ok(count);
        }
    }
}

pub const STREAM: live_stream::StreamInput = live_stream::StreamInput {
    kind: "socket",
    locator: "sinex-session:integrations",
};

pub struct SessionSocketParser;

fn take_str(m: &mut Map<String, Value>, k: &str) -> Option<String> {
    match m.remove(k) {
        Some(Value::String(s)) if !s.is_empty() => Some(s),
        Some(Value::Number(n)) => Some(n.to_string()),
        _ => None,
    }
}

fn take_i64(m: &mut Map<String, Value>, k: &str) -> Option<i64> {
    match m.remove(k) {
        Some(Value::Number(n)) => n.as_i64(),
        Some(Value::String(s)) => s.parse().ok(),
        _ => None,
    }
}

impl StatelessParser for SessionSocketParser {
    type Record<'a> = live_stream::Captured;
    type Payload = Produced;

    fn parse(
        &self,
        record: &live_stream::Captured,

        _context: &sinex_source_core::RecordContext<'_>,
    ) -> Result<Vec<Produced>, RecordError> {
        let received_at = record.received;
        let mut m: Map<String, Value> =
            serde_json::from_slice(&record.bytes).record("not a JSON object")?;
        let source = take_str(&mut m, "source").record("no `source`")?;
        let event = take_str(&mut m, "event").record("no `event`")?;
        let out = match source.as_str() {
            "neovim" | "vim" => Produced::Editor(EditorReport {
                received_at,
                editor: source,
                event,
                path: take_str(&mut m, "path"),
                filetype: take_str(&mut m, "filetype"),
                cwd: take_str(&mut m, "cwd"),
                pid: take_i64(&mut m, "pid").and_then(|p| u32::try_from(p).ok()),
                extra: m,
            }),
            "kitty" if event == "scrollback" => {
                let captured = scrollback(received_at, m)?;
                // Rows that left kitty's bounded history before the
                // integration read them: their count stays on the capture,
                // and the interval before it is a gap in the window's text.
                let lost = match captured.extra.get("rows_lost") {
                    None | Some(Value::Null) => 0,
                    Some(count) => count.as_u64().record("`rows_lost` is not a row count")?,
                };
                let gap = (lost > 0).then(|| {
                    Produced::Gap(sinex_model::event_types::capture::Gap {
                        stream: format!(
                            "kitty-scrollback:{}:{}:{}",
                            captured.host.as_deref().unwrap_or_default(),
                            captured
                                .kitty_pid
                                .map(|pid| pid.to_string())
                                .unwrap_or_default(),
                            captured.window_id
                        ),
                        start: None,
                        end: Some(received_at),
                        reason: "overflow".into(),
                        sequence: None,
                    })
                });
                return Ok(gap
                    .into_iter()
                    .chain([Produced::Scrollback(captured)])
                    .collect());
            }
            "kitty" => Produced::Terminal(TerminalReport {
                received_at,
                terminal: source,
                event,
                window_id: take_i64(&mut m, "window_id"),
                execution: take_str(&mut m, "execution"),
                cwd: take_str(&mut m, "cwd"),
                cmdline: take_str(&mut m, "cmdline"),
                exit_status: take_i64(&mut m, "exit_status"),
                title: take_str(&mut m, "title"),
                output: match m.remove("output") {
                    Some(Value::String(ansi)) => Some(plain(&ansi)),
                    _ => None,
                },
                extra: m,
            }),
            "asciinema" if event == "recording_gap" => {
                let session = take_str(&mut m, "session").record("no recording session")?;
                Produced::Gap(sinex_model::event_types::capture::Gap {
                    stream: format!("terminal.asciinema:{session}"),
                    // A report may wait offline. Its arrival is neither the
                    // instant recording stopped nor evidence that it resumed.
                    start: None,
                    end: None,
                    reason: take_str(&mut m, "reason").record("no recording gap reason")?,
                    sequence: None,
                })
            }
            "shell" if event == "command" => Produced::Command(command(m)?),
            other => return Err(RecordError::new(format!("unknown producer `{other}`"))),
        };
        Ok(vec![out])
    }
}

/// One finished execution the shell integration reported. The execution
/// token, shell, host, command and start are required; the rest may be
/// unknown.
fn command(mut m: Map<String, Value>) -> Result<CommandReported, RecordError> {
    let required = |m: &mut Map<String, Value>, key: &str| {
        take_str(m, key).record_with(|| format!("no `{key}`"))
    };
    let execution = required(&mut m, "execution")?;
    let shell = required(&mut m, "shell")?;
    let host = required(&mut m, "host")?;
    // The command line is kept exactly as the shell received it.
    let command = match m.remove("command") {
        Some(Value::String(command)) => command,
        _ => return Err(RecordError::new("no `command`")),
    };
    let started_at: Timestamp = m
        .remove("started_at")
        .and_then(|v| serde_json::from_value(v).ok())
        .record("no readable `started_at`")?;
    let git_identity = match m.remove("git_identity") {
        None | Some(Value::Null) => None,
        Some(value) => {
            Some(serde_json::from_value::<GitIdentity>(value).record("unreadable `git_identity`")?)
        }
    };
    Ok(CommandReported {
        execution,
        shell,
        host,
        command,
        cwd: take_str(&mut m, "cwd"),
        started_at,
        duration_ns: take_i64(&mut m, "duration_ns"),
        exit_code: take_i64(&mut m, "exit_code"),
        session: take_str(&mut m, "session"),
        atuin_id: take_str(&mut m, "atuin_id"),
        git_identity,
        extra: m,
    })
}

/// One finished execution as the shell integration reports it, before it
/// is written to the socket.
#[derive(Clone, Debug, PartialEq)]
pub struct ShellReport {
    pub execution: String,
    pub shell: String,
    pub host: String,
    pub command: String,
    pub cwd: Option<String>,
    pub started_at: Timestamp,
    pub duration_ns: Option<i64>,
    pub exit_code: Option<i64>,
    pub session: Option<String>,
    pub atuin_id: Option<String>,
    pub atuin_session: Option<String>,
    pub terminal_identity: Option<TerminalIdentity>,
    pub origin: Option<String>,
    pub git_identity: Option<GitIdentity>,
}

/// The socket line for a report: what [`SessionSocketParser`] reads as
/// `command.reported`.
pub fn shell_line(report: &ShellReport) -> Value {
    let mut line = Map::new();
    line.insert("source".into(), Value::from("shell"));
    line.insert("event".into(), Value::from("command"));
    line.insert("execution".into(), Value::from(report.execution.clone()));
    line.insert("shell".into(), Value::from(report.shell.clone()));
    line.insert("host".into(), Value::from(report.host.clone()));
    line.insert("command".into(), Value::from(report.command.clone()));
    line.insert(
        "started_at".into(),
        serde_json::to_value(report.started_at).expect("times serialize"),
    );
    let mut optional = |key: &str, value: Option<Value>| {
        if let Some(value) = value {
            line.insert(key.into(), value);
        }
    };
    optional("cwd", report.cwd.clone().map(Value::from));
    optional("duration_ns", report.duration_ns.map(Value::from));
    optional("exit_code", report.exit_code.map(Value::from));
    optional("session", report.session.clone().map(Value::from));
    if let Some(id) = &report.atuin_id {
        optional("atuin_id", Some(Value::from(id.clone())));
        optional(
            "atuin_session",
            report.atuin_session.clone().map(Value::from),
        );
    }
    optional("execution_origin", report.origin.clone().map(Value::from));
    optional(
        "git_identity",
        report
            .git_identity
            .as_ref()
            .map(|identity| serde_json::to_value(identity).expect("identities serialize")),
    );
    // Null records that there was no output adapter. Older reports omitted
    // the field and cannot say whether output was requested or where.
    line.insert(
        "terminal_identity".into(),
        serde_json::to_value(&report.terminal_identity).expect("identities serialize"),
    );
    Value::Object(line)
}

/// Repository facts beside `cwd`, observed now through common's
/// `git-identity`, the rule Polylogue's repository lookup and session hook
/// use: root commits are every root reachable from `HEAD`, sorted,
/// shallow-clone boundaries left out. None when `cwd` is not in a repository
/// with a commit, or Git takes longer than `timeout`.
///
/// `roots` is a directory of each repository's last known roots, so a
/// command reported at an unchanged or fast-forwarded HEAD does not walk the
/// whole history again. The files are disposable derived state: an
/// unreadable one means a full walk, an unwritable one is skipped.
pub fn git_identity(cwd: &Path, timeout: Duration, roots: Option<&Path>) -> Option<GitIdentity> {
    let cache = roots
        .zip(::git_identity::repository_of(cwd))
        .map(|(roots, repository)| {
            let key = blake3::hash(repository.as_os_str().as_encoded_bytes());
            roots.join(format!("{}.json", &key.to_hex()[..32]))
        });
    let known: Option<::git_identity::KnownRoots> = cache
        .as_ref()
        .and_then(|path| std::fs::read(path).ok())
        .and_then(|bytes| serde_json::from_slice(&bytes).ok());
    let (identity, next) =
        ::git_identity::observe_reusing(cwd, std::time::Instant::now() + timeout, known.as_ref())
            .ok()?;
    if known.as_ref() != Some(&next)
        && let Some(path) = &cache
    {
        // Discovery already succeeded. A cache write failure only costs a future scan.
        if let Err(e) = save_roots(path, &next) {
            eprintln!("could not cache repository roots: {}", e.kind());
        }
    }
    Some(GitIdentity {
        common_dir: identity.common_dir,
        root_commits: identity.root_commits,
        head: Some(identity.head),
        branch: identity.branch,
    })
}

/// Replaces the cached roots whole, so a concurrent reader sees the old or
/// the new set, never part of one.
fn save_roots(path: &Path, roots: &::git_identity::KnownRoots) -> std::io::Result<()> {
    let parent = path.parent().expect("a roots file has a directory");
    std::fs::create_dir_all(parent)?;
    let mut partial = tempfile::NamedTempFile::new_in(parent)?;
    std::io::Write::write_all(&mut partial, &serde_json::to_vec(roots)?)?;
    partial.persist(path).map_err(|error| error.error)?;
    Ok(())
}

/// Queue paired Kitty output through the same durable queue as shell
/// completions. General terminal events still use the integration socket.
pub fn queue_output(pending: &Path, line: &Value) -> std::io::Result<()> {
    let execution = line["execution"]
        .as_str()
        .and_then(|value| uuid::Uuid::parse_str(value).ok());
    let coverage = line["output_coverage"].as_str();
    if line["source"] != "kitty"
        || line["event"] != "cmd_end"
        || !execution.is_some_and(|id| id.get_version_num() == 7)
        || !matches!(
            (coverage, &line["output"]),
            (Some("complete" | "partial"), Value::String(_))
                | (Some("partial" | "unavailable"), Value::Null)
        )
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "invalid paired terminal output report",
        ));
    }
    queue_report(pending, line)
}

/// Place a complete report before the capture claims it. A socket write
/// could fail after sending a prefix, and is not an acknowledgment that Sinex holds the bytes.
pub fn queue_report(pending: &Path, line: &Value) -> std::io::Result<()> {
    write_report(pending, &format!("{}.json", uuid::Uuid::now_v7()), line)
}

fn write_report(pending: &Path, name: &str, line: &Value) -> std::io::Result<()> {
    use std::os::unix::fs::DirBuilderExt;
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(pending)?;
    std::fs::File::open(pending.parent().expect("pending directory has a parent"))?.sync_all()?;
    sinex_transport::durable::write_replacing(&pending.join(name), 0o600, |file| {
        std::io::Write::write_all(file, &serde_json::to_vec(line)?)
    })
    .map_err(|(step, error)| {
        std::io::Error::new(error.kind(), format!("queue report at {step:?}: {error}"))
    })
}

/// A complete gap that is invisible to the drainer until the launcher or
/// recovery publishes it. Renaming consumes the only outstanding report.
pub struct RecordingReport<'a> {
    pub pending: &'a Path,
    pub session: uuid::Uuid,
}

impl RecordingReport<'_> {
    fn name(&self) -> String {
        format!(".{}.recording", self.session)
    }

    /// Start with interruption, or atomically replace it with the observed failure.
    pub fn stage(&self, reason: &str) -> std::io::Result<()> {
        write_report(
            self.pending,
            &self.name(),
            &serde_json::json!({
                "source": "asciinema", "event": "recording_gap",
                "session": self.session, "reason": reason,
            }),
        )
    }

    /// Publish the staged file directly, including after an interrupted replacement.
    pub fn publish(&self) -> std::io::Result<()> {
        sinex_transport::durable::place(
            &self.pending.join(self.name()),
            &self.pending.join(format!("{}.json", self.session)),
        )
    }

    /// Verified normal completion leaves no gap for recovery to publish.
    pub fn cancel(&self) -> std::io::Result<()> {
        match std::fs::remove_file(self.pending.join(self.name())) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
            Ok(()) => std::fs::File::open(self.pending)?.sync_all(),
        }
    }
}

fn drain_reports(pending: &Path, writer: &Arc<Mutex<SpoolWriter>>) -> std::io::Result<u64> {
    let entries = match std::fs::read_dir(pending) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error),
    };
    let mut reports = entries
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<std::io::Result<Vec<_>>>()?;
    reports.retain(|path| {
        path.extension()
            .is_some_and(|extension| extension == "json")
    });
    reports.sort();
    if reports.is_empty() {
        return Ok(0);
    }
    let mut writer = writer
        .lock()
        .map_err(|e| std::io::Error::other(format!("spool lock poisoned: {e}")))?;
    for path in &reports {
        let at = writer.now();
        writer.append(at, &std::fs::read(path)?)?;
    }
    writer.sync()?;
    for path in &reports {
        std::fs::remove_file(path)?;
    }
    std::fs::File::open(pending)?.sync_all()?;
    Ok(reports.len() as u64)
}

fn plain(ansi: &str) -> String {
    let mut text = String::with_capacity(ansi.len());
    strip_escapes(ansi, &mut text);
    text
}

/// A kitty window's lines from `from_line` on, of the `lines` it held: the
/// integration sends only lines it has not sent before. The text is read
/// like a lake snapshot's.
fn scrollback(
    received_at: Timestamp,
    mut m: Map<String, Value>,
) -> Result<ScrollbackCaptured, RecordError> {
    let window_id = take_i64(&mut m, "window_id").record("no `window_id`")?;
    let count = |m: &mut Map<String, Value>, key: &str| {
        take_i64(m, key)
            .and_then(|n| u64::try_from(n).ok())
            .record_with(|| format!("no `{key}`"))
    };
    let lines = count(&mut m, "lines")?;
    let from_line = count(&mut m, "from_line")?;
    let text = crate::sources::kitty_scrollback::plain_lines(
        &take_str(&mut m, "text").unwrap_or_default(),
    );
    Ok(ScrollbackCaptured {
        captured_at: received_at,
        host: take_str(&mut m, "host"),
        kitty_pid: take_i64(&mut m, "kitty_pid").and_then(|p| u32::try_from(p).ok()),
        window_id,
        title: take_str(&mut m, "title"),
        cwd: take_str(&mut m, "cwd"),
        lines,
        continues: from_line > 0,
        new_lines: text.len() as u64,
        text: text.join("\n"),
        extra: m,
    })
}

/// `stage --parser integration-socket SPOOL`: lines the editor and terminal
/// integrations write to the integration socket (the `socket` option, or the default path),
/// captured into SPOOL.
pub const FORMAT: InputFormat = InputFormat {
    discovery: DiscoverySpec {
        captured_by: CapturedBy::Session,
        capabilities: &["runtime"],
        streams: &[CaptureStream {
            spool: "integrations",
            options: &[],
            capabilities: &[],
        }],
        ..DiscoverySpec::DEFAULT
    },
    plan: Some(|i, s, _| Ok(sinex_source_core::binding::single(&SPEC, i, s))),
    reader: Some(|_, b| Ok(STREAM.reader(b))),
    capture: Some(|b, context, stop| {
        let (socket, pending) = match b.settings.option("socket") {
            Some(path) => (
                PathBuf::from(path),
                Path::new(path).with_extension("pending"),
            ),
            None => (
                default_path(context)
                    .ok_or("no integration socket path (XDG_RUNTIME_DIR unset)")?,
                pending_path(context).ok_or("no integration queue path")?,
            ),
        };
        capture_until(&socket, &pending, &b.input, stop).map_err(|e| e.to_string())
    }),
    ..crate::sources::declare(
        "integration-socket",
        || vec![&SPEC],
        |_b| Ok(Box::new(SessionSocket(Stateless(SessionSocketParser)))),
    )
};

#[cfg(test)]
mod tests;
