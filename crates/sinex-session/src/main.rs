//! `sinex-session`: live sources that need the operator's graphical session
//! (the Hyprland socket, the session bus, the
//! clipboard, the editor and terminal integration socket, file changes,
//! screen stills and PipeWire audio). An outside producer of `sinexd` over the
//! NATS ingress; files the operator's programs keep (shell histories,
//! databases, notes) are read by `sinexd`.
//!
//! Capture and publishing are separate steps with the spool between them:
//! capture writes what arrives to disk first, so nothing is lost while the
//! daemon or the bus is away, and publishing drains the spool through the
//! same drivers and parsers `sinexd` uses.
//!
//! The runtime has one async worker, independent of the CPU count, so
//! transport keeps running while the main loop reads spools synchronously;
//! captures run on their own threads and startup and health snapshots on the
//! blocking pool. Shell integration reports the socket cannot receive are
//! written whole to the session's pending directory, appended to the spool
//! and synced when capture starts, then removed.
use clap::{Parser, Subcommand};
use sinex_sources::live;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

mod record;

#[derive(Parser)]
#[command(name = "sinex-session", about = "Session-bound Sinex sources")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Capture one live source into its spool until it ends (or for a while).
    Capture(Live),
    /// Capture the session's sources and produce them to `sinexd` over the
    /// NATS ingress, until stopped.
    Run(Run),
    /// Record one interactive shell as an output-only asciicast.
    Record(record::Record),
    /// Queue one finished execution in the session integration capture.
    /// Called by the shell hooks.
    #[command(hide = true)]
    ReportCommand(ReportCommand),
    /// Queue one paired terminal-output observation from standard input.
    #[command(hide = true)]
    ReportOutput,
    /// Print one clipboard frame for the content on standard input (run by
    /// `wl-paste --watch`).
    #[command(hide = true)]
    ClipboardFrame {
        #[arg(long, default_value = "clipboard")]
        selection: String,
    },
}

#[derive(clap::Args)]
struct Run {
    /// The NATS server, with this producer's user in the URL when the server
    /// requires one (`nats://NAME@HOST:PORT`).
    #[arg(long)]
    nats: String,
    /// That user's password, read from this file.
    #[arg(long)]
    nats_password_file: Option<PathBuf>,
    /// Subject root (`sinex` unless several deployments share a server).
    #[arg(long, default_value = "sinex")]
    subject_root: String,
    /// This producer's name, as its credentials allow.
    #[arg(long)]
    producer: String,
    /// The content store `sinexd` uses on this host.
    #[arg(long)]
    store: PathBuf,
    /// Check unfinished terminal sessions in this launcher's recording root.
    #[arg(long)]
    recording_root: Option<PathBuf>,
    /// Where spools and positions live.
    #[arg(long)]
    state: PathBuf,
    #[arg(long, default_value = "localhost")]
    host: String,
    /// Host inputs, settings and source exclusions.
    #[arg(long)]
    sources: Option<PathBuf>,
    /// A directory whose file changes to capture; repeatable.
    #[arg(long = "watch")]
    watch: Vec<PathBuf>,
    /// Seconds between productions of what was captured.
    #[arg(long, default_value_t = 2)]
    every: u64,
    /// Publish stopped spools and verify the committed positions.
    #[arg(long, conflicts_with = "seconds")]
    drain: bool,
    /// Stop after this many seconds.
    #[arg(long)]
    seconds: Option<u64>,
}

#[derive(clap::Args)]
struct ReportCommand {
    /// `zsh`, `bash` or `fish`.
    #[arg(long)]
    shell: String,
    /// The execution token the shell made when the command started.
    #[arg(long)]
    execution: String,
    /// When the command started, in nanoseconds since the Unix epoch.
    #[arg(long)]
    started_at_ns: i128,
    /// When it ended, in nanoseconds since the Unix epoch.
    #[arg(long)]
    ended_at_ns: Option<i128>,
    #[arg(long, allow_hyphen_values = true)]
    exit: Option<i64>,
    #[arg(long)]
    cwd: Option<std::path::PathBuf>,
    /// The shell's process ID.
    #[arg(long)]
    session: Option<String>,
    /// The Atuin history row started for this execution.
    #[arg(long)]
    atuin_id: Option<String>,
    /// The Atuin session in which that row was started.
    #[arg(long)]
    atuin_session: Option<String>,
    /// The Kitty window given the execution's start token.
    #[arg(long, requires = "kitty_pid")]
    kitty_output_window: Option<u32>,
    /// The Kitty process that owns that window.
    #[arg(long, requires = "kitty_output_window")]
    kitty_pid: Option<u32>,
    /// Explicit automation or assisted origin. Omission stays unknown.
    #[arg(long, value_parser = ["automation", "assisted"])]
    origin: Option<String>,
    /// The command line, exactly as the shell received it.
    #[arg(last = true, allow_hyphen_values = true)]
    command: Vec<String>,
}

#[derive(clap::Args)]
struct Live {
    /// The live format (`hyprland`, `dbus`,
    /// `clipboard`, `producers`, `media`, `file-watch`, `journald`, `linux-resources`).
    format: String,
    #[arg(long)]
    spool: PathBuf,
    /// Source settings, exclusions and discovery context. Explicit --option values take precedence.
    #[arg(long)]
    sources: Option<PathBuf>,
    /// A source option as `key=value` (`selection=primary`, `kind=screen`,
    /// `every=60`, `roots=/home/me`); repeatable.
    #[arg(long = "option")]
    options: Vec<String>,
    /// Stop after this many seconds; capture until the source ends otherwise.
    #[arg(long)]
    seconds: Option<u64>,
}

fn main() -> ExitCode {
    let environment = std::env::vars().collect();
    match Cli::parse().command {
        Command::Record(args) => record::run(args, environment),
        Command::Run(run) => {
            let runtime = runtime();
            match runtime.block_on(produce(run, environment)) {
                Ok(()) => ExitCode::SUCCESS,
                Err(e) => fail(e),
            }
        }
        Command::ReportCommand(report) => match report_command(report, environment) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => fail(error),
        },
        Command::ReportOutput => match report_output(environment) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => fail(error),
        },
        Command::ClipboardFrame { selection } => {
            match sinex_sources::sources::clipboard::print_frame(&selection) {
                Ok(()) => ExitCode::SUCCESS,
                Err(e) => fail(e.to_string()),
            }
        }
        Command::Capture(live) => match runtime().block_on(capture(live, environment)) {
            Ok(n) => {
                println!("captured {n}");
                ExitCode::SUCCESS
            }
            Err(e) => fail(e),
        },
    }
}

fn runtime() -> tokio::runtime::Runtime {
    // The root future reads spools synchronously. Keep transport tasks on a
    // dedicated scheduler; captures and blocking work already own their threads.
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("tokio runtime")
}

fn integration_context(
    environment: std::collections::BTreeMap<String, String>,
) -> sinex_source_core::discovery::DiscoveryContext {
    sinex_source_core::discovery::DiscoveryContext::from_environment(
        "localhost",
        PathBuf::new(),
        environment,
    )
}

fn integration_pending(
    context: &sinex_source_core::discovery::DiscoveryContext,
) -> Result<PathBuf, String> {
    sinex_sources::sources::session_socket::pending_path(context)
        .ok_or_else(|| "no integration queue".into())
}

fn report_output(environment: std::collections::BTreeMap<String, String>) -> Result<(), String> {
    use sinex_sources::sources::session_socket;
    let line = serde_json::from_reader(std::io::stdin().lock()).map_err(|e| e.to_string())?;
    session_socket::queue_output(
        &integration_pending(&integration_context(environment))?,
        &line,
    )
    .map_err(|e| e.to_string())
}

fn report_command(
    report: ReportCommand,
    environment: std::collections::BTreeMap<String, String>,
) -> Result<(), String> {
    use sinex_model::event_types::work::TerminalIdentity;
    use sinex_sources::sources::session_socket::{self, ShellReport};
    let host = std::fs::read_to_string("/proc/sys/kernel/hostname")
        .map_err(|e| e.to_string())?
        .trim()
        .to_owned();
    let session = environment
        .get("SINEX_TERMINAL_SESSION")
        .filter(|value| !value.is_empty())
        .cloned()
        .or(report.session);
    let context = integration_context(environment);
    let pending = integration_pending(&context)?;
    let roots =
        session_socket::default_path(&context).map(|socket| socket.with_extension("git-roots"));
    let execution: uuid::Uuid = report
        .execution
        .parse()
        .map_err(|e| format!("invalid execution UUID: {e}"))?;
    if execution.get_version_num() != 7 {
        return Err("invalid execution UUID: expected version 7".into());
    }
    let started_at =
        sinex_model::Timestamp::from_unix_ns(report.started_at_ns).map_err(|e| e.to_string())?;
    let duration_ns = report
        .ended_at_ns
        .and_then(|end| i64::try_from(end - report.started_at_ns).ok())
        .filter(|ns| *ns >= 0);
    let probe = Duration::from_millis(200);
    let terminal_identity =
        report
            .kitty_pid
            .zip(report.kitty_output_window)
            .map(|(process_id, window_id)| TerminalIdentity {
                host: host.clone(),
                boot_id: std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
                    .ok()
                    .map(|id| id.trim().to_owned()),
                adapter: "kitty".into(),
                process_id,
                window_id: window_id.to_string(),
                parent_process_id: None,
            });
    let line = session_socket::shell_line(&ShellReport {
        execution: execution.to_string(),
        shell: report.shell,
        host,
        command: report.command.join(" "),
        git_identity: report
            .cwd
            .as_deref()
            .and_then(|cwd| session_socket::git_identity(cwd, probe, roots.as_deref())),
        cwd: report.cwd.map(|cwd| cwd.display().to_string()),
        started_at,
        duration_ns,
        exit_code: report.exit,
        session,
        atuin_id: report.atuin_id.filter(|id| !id.is_empty()),
        atuin_session: report.atuin_session.filter(|id| !id.is_empty()),
        terminal_identity,
        origin: report.origin,
    });
    session_socket::queue_report(&pending, &line).map_err(|e| e.to_string())
}

fn fail(e: String) -> ExitCode {
    eprintln!("sinex-session: {e}");
    ExitCode::FAILURE
}

fn secs(s: Option<u64>) -> Option<Duration> {
    s.map(Duration::from_secs)
}

async fn capture(
    live: Live,
    environment: std::collections::BTreeMap<String, String>,
) -> Result<u64, String> {
    let shutdown = sinex_source_core::capture::shutdown_signal().map_err(|e| e.to_string())?;
    let stop = std::sync::Arc::new(sinex_source_core::capture::CaptureStop::new(
        sinex_model::Timestamp::now,
        secs(live.seconds),
    ));
    let task_stop = stop.clone();
    let context = resolved(
        live.sources.as_deref(),
        "localhost",
        live.spool.clone(),
        environment,
        &[],
    )?;
    let mut task = tokio::task::spawn_blocking(move || capture_source(live, &context, &task_stop));
    let result = tokio::select! {
        result = &mut task => result.map_err(|e| e.to_string())?,
        _ = shutdown => {
            stop.stop();
            task.await.map_err(|e| e.to_string())?
        }
    };
    stop.stop();
    result
}

fn capture_source(
    live: Live,
    context: &sinex_source_core::discovery::DiscoveryContext,
    stop: &sinex_source_core::capture::CaptureStop,
) -> Result<u64, String> {
    sinex_sources::discovery::validate(context)?;
    let format = sinex_sources::sources::format(&live.format)
        .filter(|format| format.capture.is_some())
        .ok_or_else(|| format!("{}: not a live source", live.format))?;
    let spec = (format.specs)()[0];
    if let Some(Some(exclusion)) = context.exclude.get(spec.name) {
        return Err(format!("{} is excluded: {}", spec.name, exclusion.reason));
    }
    let configured = context.sources.get(spec.name).cloned().unwrap_or_default();
    let mut options = serde_json::Map::new();
    if format
        .discovery
        .streams
        .iter()
        .any(|stream| stream.capabilities.contains(&"watch"))
    {
        options.insert("roots".into(), serde_json::json!(context.watch));
    }
    if !configured.options.is_null() {
        options.extend(
            configured
                .options
                .as_object()
                .ok_or_else(|| format!("{} options must be an object", spec.name))?
                .clone(),
        );
    }
    if let Some(overrides) = live::options(&live.options)?.as_object() {
        options.extend(overrides.clone());
    }
    let (format, mut binding) = live::binding(
        &live.format,
        &live.spool,
        &context.host,
        serde_json::Value::Object(options),
    )?;
    binding.settings.class = configured.class;
    binding.settings.zone = configured.zone;
    live::capture_once(
        live::CaptureMode::Standalone,
        format.catches_up,
        format.capture.expect("live formats capture"),
        &binding,
        context,
        stop,
    )
}

/// The rendered configuration a producer runs with, resolved once at start:
/// the unit restarts when the rendered file changes.
fn resolved(
    sources: Option<&std::path::Path>,
    host: &str,
    spool: PathBuf,
    environment: std::collections::BTreeMap<String, String>,
    watch: &[PathBuf],
) -> Result<sinex_source_core::discovery::DiscoveryContext, String> {
    let configuration = sources
        .map(sinex_sources::discovery::Configuration::load)
        .transpose()?
        .unwrap_or_default();
    let mut context = configuration.resolve(host, spool, environment, watch);
    sinex_sources::discovery::apply_exclusions(&mut context.exclude);
    Ok(context)
}

fn requested(
    run: &Run,
    context: &sinex_source_core::discovery::DiscoveryContext,
) -> Result<sinex_sources::discovery::CapturePlan, String> {
    use sinex_sources::discovery::{self, CapturedBy};
    if run.drain {
        return Ok(discovery::CapturePlan {
            bindings: discovery::spools(context, CapturedBy::Session)?,
            ..Default::default()
        });
    }
    discovery::captures(context, CapturedBy::Session)
}

/// Capture threads write spools; the shared loop produces what they wrote.
async fn produce(
    run: Run,
    environment: std::collections::BTreeMap<String, String>,
) -> Result<(), String> {
    use sinex_source_core::drivers::producer::Store;

    let context = resolved(
        run.sources.as_deref(),
        &run.host,
        run.state.join("spool"),
        environment,
        &run.watch,
    )?;
    let desktop_notifications = context.environment.contains_key("DBUS_SESSION_BUS_ADDRESS");
    let plan = requested(&run, &context)?;
    if let Some(root) = &run.recording_root {
        let pending = integration_pending(&context)?;
        record::recover(root, &pending).map_err(|e| format!("recover terminal recordings: {e}"))?;
    }
    let store = Store::open(&run.store).map_err(|e| format!("content store: {e}"))?;
    let connection = live::Connection {
        clock: sinex_model::Timestamp::now,
        url: run.nats.clone(),
        password_file: run.nats_password_file.clone(),
        subjects: sinex_protocol::Subjects::new(run.subject_root.clone()),
        producer: run.producer.clone(),
        upload: false,
        ack_wait: sinex_source_core::drivers::producer::ACK_WAIT,
        retry: live::Backoff::PUBLISHING,
    };
    if run.drain {
        return live::drain(
            &connection,
            &store,
            &run.state.join("positions"),
            &context,
            plan.bindings,
        )
        .await;
    }
    let until = run
        .seconds
        .map(|s| std::time::Instant::now() + Duration::from_secs(s));
    live::run(
        connection,
        &store,
        &run.state.join("positions"),
        &context,
        desktop_notifications,
        || requested(&run, &context),
        Duration::from_secs(run.every),
        until,
    )
    .await
}
