//! `sinexctl`: the CLI and MCP server, using the existing command table and
//! typed selection-step declarations to call the daemon's API. A small offline
//! mode diagnoses a stopped daemon without writing anything.
//!
//! Exit codes come from the shared failure table in `command-surface`: 0
//! done, 1 a read that matched nothing, and for a failure its kind's code (2
//! a request to fix, 3 refused, 4 not found, a conflict or a broken part, 5
//! stopped early, 6 the daemon or a part it needs not running, 7 timed out).
//! With `--json`, existing commands print `{"error": …}` for a failure.
//! Selection lines retain the shared typed answer envelope. Both use stdout.
mod execution;
mod execution_feed;
mod line;
mod mcp;
mod output;
mod sql;
mod status_text;

mod diagnostics;

use clap::{Arg, ArgAction, ArgMatches, Command};
use command_surface::{Failure, FailureKind};
use serde_json::{Map, Value, json};
use sinex_client::{self as client, Client, Endpoint};
use sinex_protocol::{COMMANDS, Reply, Request};
use std::path::PathBuf;
use std::process::ExitCode;

/// The exit code of a read that succeeded and matched nothing.
const EMPTY: u8 = 1;

fn default_socket() -> PathBuf {
    std::env::var_os("XDG_RUNTIME_DIR")
        .map(|d| PathBuf::from(d).join("sinex/sinexd.sock"))
        .unwrap_or_else(|| PathBuf::from("/run/sinex/sinexd.sock"))
}

fn default_token_file() -> PathBuf {
    std::env::var_os("SINEX_TOKEN_FILE")
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("XDG_CONFIG_HOME")
                .map(PathBuf::from)
                .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".config")))
                .map(|c| c.join("sinex/token"))
        })
        .unwrap_or_else(|| PathBuf::from("/etc/sinex/token"))
}

fn default_capture_state() -> Option<PathBuf> {
    std::env::var_os("SINEX_CAPTURE_STATE")
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("XDG_STATE_HOME")
                .map(PathBuf::from)
                .or_else(|| {
                    std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".local/state"))
                })
                .map(|root| root.join("sinex-session"))
        })
}

/// The package version and the source revision this build records.
fn version() -> &'static str {
    static VERSION: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        format!(
            "{} {}",
            env!("CARGO_PKG_VERSION"),
            sinex_commands::build().unwrap_or("(source revision not recorded)")
        )
    });
    &VERSION
}

/// The CLI, generated from the command table, plus the local commands.
fn cli() -> Command {
    let mut app =
        Command::new("sinexctl")
            .about("Query and operate Sinex")
            .version(version())
            .after_help(format!(
                "Selection form: sinexctl 'SELECTION' [OPTIONS] [VERBS...]\nUnits include events, commands, shell-sessions, materials, runs, sources, archive and failures; `sinexctl help query` explains the query language with examples.\nCurrent selection verbs: {}.\n`sinexctl REF read` shows one event; `sinexctl 'QUERY' read --follow [--after POSITION] [--until-idle]` streams matching changes. `sinexctl yesterday recall`, `sinexctl latest recall --cwd DIR` and `sinexctl 'last 2h' recall` build recall packs.\nDeclared reads:\n{}Use --request JSON|- to execute an exact typed read continuation.\nUse --json for the complete typed answer, including committed results and next requests.",
                sinex_commands::verbs_help(),
                sinex_commands::declarations().help().replace("sinex ", "  sinexctl "),
            ))
            .arg(Arg::new("deadline").long("deadline").global(true)
                .value_name("MS|none").value_parser(str::parse::<command_surface::Deadline>)
                .help("read execution budget in milliseconds; none waits without a deadline"))
            .arg(Arg::new("endpoint").long("endpoint").global(true).help(
                "unix:/path/to/socket or http://127.0.0.1:PORT (default: $SINEX_ENDPOINT, else the daemon's socket)",
            ))
            .arg(Arg::new("token-file").long("token-file").global(true).help(
                "file holding the API token (default: $SINEX_TOKEN_FILE, ~/.config/sinex/token)",
            ))
            .arg(
                Arg::new("json")
                    .long("json")
                    .global(true)
                    .action(ArgAction::SetTrue)
                    .help("print results as JSON"),
            )
            .arg(
                Arg::new("all")
                    .long("all")
                    .global(true)
                    .action(ArgAction::SetTrue)
                    .help("page through the whole answer"),
            );
    app = app
        .subcommand(status_command())
        .subcommand(execution::command())
        .subcommand(execution_feed::command());
    for c in COMMANDS {
        app = app.subcommand(sinex_protocol::cli::subcommand(c));
    }
    app.subcommand(
        Command::new("dev")
            .about("Read-only developer operations")
            .after_help(line::sql_help()),
    )
    .subcommand(Command::new("mcp").about("Serve the MCP tools on stdin and stdout"))
    .subcommand(
        Command::new("doctor")
            .about(
                "Diagnose Sinex without the daemon: database, schema, content store, search index",
            )
            .arg(Arg::new("database").long("database").required(true))
            .arg(
                Arg::new("store")
                    .long("store")
                    .required(true)
                    .value_parser(clap::value_parser!(PathBuf)),
            ),
    )
    .subcommand(
        Command::new("store").about("The content store").subcommand(
            Command::new("verify")
                .about("Read every stored blob back and check it against its name (offline)")
                .arg(Arg::new("database").long("database").required(true))
                .arg(
                    Arg::new("store")
                        .long("store")
                        .required(true)
                        .value_parser(clap::value_parser!(PathBuf)),
                ),
        ),
    )
}

/// `status` runs the typed status operation; its options choose where the
/// report comes from and add the local capture report beside it.
fn status_command() -> Command {
    let spec = sinex_commands::declarations()
        .spec_named("status")
        .expect("status is declared");
    Command::new("status")
        .display_order(0)
        .about(spec.summary.clone())
        .after_help("Examples:\n  sinexctl status\n  sinexctl status --offline --database postgresql:///sinex")
        .arg(
            Arg::new("brief")
                .long("brief")
                .action(ArgAction::SetTrue)
                .conflicts_with("offline")
                .help("only the verdict, its reasons and each source's state and last event"),
        )
        .arg(Arg::new("capture-state").long("capture-state").value_parser(clap::value_parser!(PathBuf)).help(
            "local capture state directory (default: $SINEX_CAPTURE_STATE or $XDG_STATE_HOME/sinex-session)",
        ))
        .arg(
            Arg::new("offline")
                .long("offline")
                .action(ArgAction::SetTrue)
                .help("read the database directly; works while the daemon is down"),
        )
        .arg(
            Arg::new("database")
                .long("database")
                .help("database URL, for --offline"),
        )
        .arg(
            Arg::new("sources")
                .long("sources")
                .value_parser(clap::value_parser!(PathBuf))
                .default_value("/etc/sinex/sources.json")
                .help("the daemon's sources configuration, for --offline: which derivations are turned off (read when it exists)"),
        )
}

/// A command's arguments as the JSON object its request is built from.
fn arguments(spec: &sinex_protocol::Command, m: &ArgMatches) -> Map<String, Value> {
    sinex_protocol::cli::arguments(spec, m)
}

fn client(m: &ArgMatches) -> Result<Client, Failure> {
    client_options(
        m.get_one::<String>("endpoint").cloned(),
        m.get_one::<String>("token-file").cloned(),
        m.get_one::<command_surface::Deadline>("deadline")
            .copied()
            .unwrap_or_default(),
    )
}

fn client_options(
    endpoint: Option<String>,
    token_file: Option<String>,
    deadline: command_surface::Deadline,
) -> Result<Client, Failure> {
    let endpoint = match endpoint.or_else(|| std::env::var("SINEX_ENDPOINT").ok()) {
        Some(e) => Endpoint::parse(&e)?,
        None => Endpoint::Unix(default_socket()),
    };
    let path = token_file
        .as_ref()
        .map(PathBuf::from)
        .unwrap_or_else(default_token_file);
    let token = std::fs::read_to_string(&path)
        .map_err(|e| {
            Failure::new(
                FailureKind::NotConfigured,
                format!("token file {}: {e}", path.display()),
            )
            .with_hint(
                "sinexd writes read.token, agent.token and operator.token in its token directory; \
                 put one at this path or name it with --token-file",
            )
        })?
        .trim()
        .to_string();
    Ok(Client {
        endpoint,
        token,
        deadline,
    })
}

/// A failure as the terminal shows it: the message, the input line with a
/// caret, then the hint, a runnable correction and the candidates.
fn describe(failure: &Failure) -> String {
    let mut text = failure.message.clone();
    if let Some(caret) = failure.caret() {
        text.push('\n');
        text.push_str(caret);
    }
    if let Some(hint) = &failure.hint {
        text.push_str(&format!("\nhint: {hint}"));
    }
    match failure.suggestion() {
        Some(command_surface::Suggestion::Query(query)) => {
            text.push_str(&format!("\ntry: {query}"));
        }
        Some(command_surface::Suggestion::Request(request)) => {
            text.push_str(&format!(
                "\ntry: {}",
                serde_json::to_string(request).expect("requests serialize")
            ));
        }
        None => {}
    }
    if !failure.candidates().is_empty() {
        text.push_str(&format!(
            "\ncandidates: {}",
            failure.candidates().join(", ")
        ));
    }
    text
}

/// Report `failure` and exit with its kind's code.
fn fail(failure: &Failure, json: bool) -> ExitCode {
    if json {
        print_json(&json!({ "error": failure }));
    } else {
        eprintln!("sinexctl: {}", describe(failure));
    }
    ExitCode::from(failure.kind.exit_code())
}

/// A local failure of the CLI itself: an argument or file it cannot use.
fn local(kind: FailureKind, message: impl Into<String>) -> Failure {
    Failure::new(kind, message)
}

/// The file `library-open` opens and its player: a copy on this machine that
/// still holds the item's bytes, else the bytes the daemon has stored,
/// written out for the player. A named rendition is the daemon's to find.
async fn file_to_open(
    client: &Client,
    item: &str,
    rendition: Option<&str>,
) -> Result<(String, &'static str), Failure> {
    async fn ask(client: &Client, name: &str, request: Request) -> Result<Value, Failure> {
        match client.call(&request).await {
            Ok((_, Reply::Ok { result })) => Ok(result),
            Ok((_, Reply::Failed { failure } | Reply::StoppedEarly { failure, .. })) => {
                Err(failure)
            }
            Err(e) => Err(e.failure(name)),
        }
    }
    fn field<'a>(answer: &'a Value, operation: &str, name: &str) -> Result<&'a str, Failure> {
        answer[name].as_str().ok_or_else(|| {
            client::protocol_mismatch(operation, format!("the answer named no {name}"))
        })
    }
    if rendition.is_none() {
        let request = Request::LibraryItem {
            item: item.to_owned(),
        };
        let view = ask(client, "library-item", request).await?;
        let content = field(&view, "library-item", "content")?;
        if let Some(path) = sinex_media::verified_copy(client, content).await? {
            let media_type = field(&view, "library-item", "media_type")?;
            return Ok((
                path.to_string_lossy().into_owned(),
                sinex_media::player_for(media_type),
            ));
        }
    }
    let request = Request::LibraryOpen {
        item: item.to_owned(),
        rendition: rendition.map(str::to_owned),
    };
    let target = ask(client, "library-open", request).await?;
    let media_type = field(&target, "library-open", "media_type")?;
    Ok((
        field(&target, "library-open", "path")?.to_owned(),
        sinex_media::player_for(media_type),
    ))
}

/// `library-open`: hand the item's file to the player for its type, and
/// record the view with how long the player ran.
async fn open_and_record(client: &Client, item: &str, rendition: Option<&str>) -> ExitCode {
    let (path, player) = match file_to_open(client, item, rendition).await {
        Ok(found) => found,
        Err(failure) => return fail(&failure, false),
    };
    eprintln!("opening {path} with {player}");
    let started = std::time::Instant::now();
    let status = tokio::process::Command::new(player)
        .arg(&path)
        .stdin(std::process::Stdio::null())
        .status()
        .await;
    let seconds = started.elapsed().as_secs_f64();
    match status {
        Ok(s) if s.success() => {}
        Ok(s) => {
            return fail(
                &local(FailureKind::Io, format!("{player} exited with {s}")),
                false,
            );
        }
        Err(e) => {
            let kind = if e.kind() == std::io::ErrorKind::NotFound {
                FailureKind::NotConfigured
            } else {
                FailureKind::Io
            };
            return fail(&local(kind, format!("{player}: {e}")), false);
        }
    }
    // `xdg-open` returns at once; only a player that ran in the foreground
    // tells how long the item was open.
    let seconds = (player != "xdg-open").then_some(seconds);
    let viewed = Request::LibraryViewed {
        item: item.to_owned(),
        seconds: seconds.map(|s| (s * 10.0).round() / 10.0),
        player: Some(player.to_owned()),
    };
    let mut failure = match client.call(&viewed).await {
        Ok((_, Reply::Ok { .. })) => return ExitCode::SUCCESS,
        Ok((_, Reply::Failed { failure } | Reply::StoppedEarly { failure, .. })) => failure,
        Err(e) => e.failure("library-viewed"),
    };
    failure.message = format!("opened, but the view was not recorded: {}", failure.message);
    fail(&failure, false)
}

fn print_json(v: &Value) {
    output::emit(&format!(
        "{}\n",
        serde_json::to_string_pretty(v).expect("JSON prints")
    ));
}

/// The text an answer was rendered as (`text`: the brief, a panel,
/// `analysis-why`), printed instead of the JSON document unless `--json` is
/// given.
fn rendered_text(result: &Value) -> Option<&str> {
    result["text"].as_str()
}

/// The same list command with its filters, ready for the next page's cursor.
fn next_page_command(spec: &sinex_protocol::Command, request: &Request) -> String {
    let values = serde_json::to_value(request).expect("requests serialize");
    let quote = |value: &Value| {
        let text = value
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| value.to_string());
        format!("'{}'", text.replace('\'', "'\\''"))
    };
    let mut words = vec!["sinexctl".to_owned(), spec.name.to_owned()];
    for argument in spec
        .args
        .iter()
        .filter(|argument| argument.name != "cursor")
    {
        let value = &values[argument.name];
        if value.is_null() {
            continue;
        }
        if argument.kind == sinex_protocol::ArgKind::Bool {
            if value.as_bool() == Some(true) {
                words.push(format!("--{}", argument.flag()));
            }
            continue;
        }
        let items = value
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or(std::slice::from_ref(value));
        for item in items {
            if !argument.positional {
                words.push(format!("--{}", argument.flag()));
            }
            words.push(quote(item));
        }
    }
    words.join(" ")
}

/// `sinexctl status` and bare `sinexctl`: the status value of the typed
/// `status` operation (or, `--offline`, of the database read directly) with
/// the local capture report attached.
async fn status(matches: &ArgMatches, sub: &ArgMatches) -> ExitCode {
    let capture_state = sub
        .try_get_one::<PathBuf>("capture-state")
        .ok()
        .flatten()
        .cloned()
        .or_else(default_capture_state);
    let capture_state = capture_state.as_deref();
    let offline = sub
        .try_get_one::<bool>("offline")
        .ok()
        .flatten()
        .copied()
        .unwrap_or(false);
    let read = if offline {
        match sub.try_get_one::<String>("database").ok().flatten() {
            Some(database) => {
                let sources = sub
                    .try_get_one::<PathBuf>("sources")
                    .ok()
                    .flatten()
                    .filter(|path| path.exists());
                diagnostics::run_with("status", database, None, sources.map(PathBuf::as_path)).await
            }
            None => {
                return fail(
                    &local(FailureKind::BadRequest, "status --offline needs --database"),
                    matches.get_flag("json"),
                );
            }
        }
    } else {
        match client(matches) {
            Ok(client) => {
                let brief = sub.try_get_one::<bool>("brief").ok().flatten();
                typed_status(&client, brief.copied().unwrap_or(false)).await
            }
            Err(failure) => Err(failure),
        }
    };
    match read {
        Ok(mut status) => {
            capture_health::attach(&mut status, capture_state);
            print_status(&status, matches.get_flag("json"));
            ExitCode::SUCCESS
        }
        Err(failure) => status_error(&failure, capture_state, matches.get_flag("json")),
    }
}

async fn typed_status(client: &Client, brief: bool) -> Result<Value, Failure> {
    let mut request = command_surface::RunnableRequest::new(
        "status",
        json!(sinex_commands::Status { brief }),
        sinex_model::OperationId::new().to_string(),
    );
    request.deadline = client.deadline;
    let answer = client
        .surface::<Value>(&request)
        .await
        .map_err(|error| error.failure("status"))?;
    match answer.outcome {
        command_surface::Outcome::Ok(status)
        | command_surface::Outcome::Empty(status)
        | command_surface::Outcome::Degraded { value: status, .. } => Ok(status),
        command_surface::Outcome::Error(failure)
        | command_surface::Outcome::ErrorAfter { error: failure, .. } => Err(failure),
    }
}

/// Status when the daemon cannot answer it: why, with the local capture
/// report, which stays readable without the daemon.
fn status_error(failure: &Failure, state: Option<&std::path::Path>, json: bool) -> ExitCode {
    // A daemon that answered too late is running; only one that could not
    // be reached is unavailable.
    let daemon = if failure.kind == FailureKind::Timeout {
        "timed_out"
    } else {
        "unavailable"
    };
    let mut status = json!({"daemon": {daemon: failure.message, "error": failure}});
    capture_health::attach(&mut status, state);
    print_status(&status, json);
    ExitCode::from(failure.kind.exit_code())
}

/// The status report: a readable summary, or with `--json` the whole report.
fn print_status(status: &Value, json: bool) {
    if json {
        print_json(status);
    } else {
        output::emit(&status_text::render(status));
    }
}

/// A diagnostics report: the checks it found failing are a broken part of the
/// installation (`io`); a report that could not be made says why.
fn report_exit(report: &Value) -> ExitCode {
    if report["ok"] == Value::Bool(true) {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(FailureKind::Io.exit_code())
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    if let Ok(words) = std::env::args_os()
        .skip(1)
        .map(|word| word.into_string())
        .collect::<Result<Vec<_>, _>>()
    {
        if let Some(help) = line::help(&words) {
            output::emit(&help);
            return ExitCode::SUCCESS;
        }
        match line::parse(&words) {
            Ok(Some(line)) => return line::run(line).await,
            Ok(None) => {}
            Err((error, json)) => return line::failure(&error, json),
        }
    }
    let matches = cli().get_matches();
    let json = matches.get_flag("json");
    let (name, sub) = match matches.subcommand() {
        Some((name, sub)) => (name.to_string(), sub.clone()),
        // Bare `sinexctl`: the status view until the Today view is built.
        None => return status(&matches, &matches).await,
    };
    match name.as_str() {
        "status" => return status(&matches, &sub).await,
        "doctor" => {
            let database = sub.get_one::<String>("database").expect("required");
            let store = sub.get_one::<PathBuf>("store").expect("required");
            let report = match diagnostics::run("doctor", database, Some(store)).await {
                Ok(report) => report,
                Err(failure) => return fail(&failure, json),
            };
            if json {
                print_json(&report);
            } else {
                for c in report["checks"].as_array().into_iter().flatten() {
                    let mark = if c["ok"] == Value::Bool(true) {
                        "ok  "
                    } else {
                        "FAIL"
                    };
                    output::emit(&format!(
                        "{mark} {}: {}\n",
                        c["check"].as_str().unwrap_or("?"),
                        c["detail"].as_str().unwrap_or("")
                    ));
                }
            }
            return report_exit(&report);
        }
        "store" => {
            let Some(("verify", v)) = sub.subcommand() else {
                return fail(
                    &local(FailureKind::BadRequest, "store takes a subcommand: verify"),
                    json,
                );
            };
            let database = v.get_one::<String>("database").expect("required");
            let store = v.get_one::<PathBuf>("store").expect("required");
            return match diagnostics::run("verify-store", database, Some(store)).await {
                Ok(report) => {
                    print_json(&report);
                    report_exit(&report)
                }
                Err(failure) => fail(&failure, json),
            };
        }
        _ => {}
    }
    if name == "execution-feed" {
        return match execution_feed::run(&sub).await {
            Ok(reply) => {
                print_json(&reply);
                ExitCode::SUCCESS
            }
            Err(error) => fail(&error, true),
        };
    }
    if name == "execution" {
        let request = match execution::request(&sub) {
            Ok(request) => request,
            Err(error) => return fail(&error, true),
        };
        let result = if sub.get_one::<String>("nats").is_some() {
            execution_feed::lookup(&sub, request).await
        } else {
            match client(&matches) {
                Ok(client) => execution::read(&client, request).await,
                Err(error) => return fail(&error, true),
            }
        };
        return match result {
            Ok(value) => {
                print_json(&value);
                ExitCode::SUCCESS
            }
            Err(failure) => fail(&failure, true),
        };
    }
    let client = match client(&matches) {
        Ok(c) => c,
        Err(failure) => return fail(&failure, json),
    };
    if name == "mcp" {
        return match mcp::serve(client).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => fail(&local(FailureKind::Io, e), false),
        };
    }
    let spec = sinex_protocol::command(&name).expect("subcommands come from the table");
    let mut args = arguments(spec, &sub);
    // `unlock` names the identity file; its key goes to the daemon over the
    // socket only its user can open, and is held in memory for the session only.
    if name == "unlock"
        && let Some(Value::String(path)) = args.get("identity").cloned()
    {
        match std::fs::read_to_string(&path) {
            Ok(text) => {
                args.insert("identity".into(), Value::String(text));
            }
            Err(e) => {
                let kind = match e.kind() {
                    std::io::ErrorKind::NotFound => FailureKind::NotFound,
                    std::io::ErrorKind::PermissionDenied => FailureKind::Refused,
                    _ => FailureKind::Io,
                };
                return fail(&local(kind, format!("{path}: {e}")), json);
            }
        }
    }
    // The daemon reads staged paths as given, so they go as absolute paths.
    if name == "stage"
        && let Some(Value::Array(paths)) = args.get_mut("path")
    {
        for given in paths.iter_mut() {
            if let Value::String(text) = given {
                match std::path::absolute(&*text) {
                    Ok(path) => *text = path.display().to_string(),
                    Err(e) => {
                        return fail(&local(FailureKind::BadValue, format!("{text}: {e}")), json);
                    }
                }
            }
        }
    }
    if name == "backup" && args.get("action").and_then(Value::as_str) == Some("prepare") {
        return backup_prepare(&client, &args, json).await;
    }
    let request = match Request::from_args(&name, args.clone()) {
        Ok(r) => r,
        Err(failure) => return fail(&failure, json),
    };
    if let Request::LibraryOpen { item, rendition } = &request
        && !json
    {
        return open_and_record(&client, item, rendition.as_deref()).await;
    }
    let all = matches.get_flag("all");
    let mut request = request;
    let mut collected: Vec<Value> = Vec::new();
    loop {
        let reply = match client.call(&request).await {
            Ok((_, reply)) => reply,
            Err(e) => return fail(&e.failure(&name), json),
        };
        let result = match reply {
            Reply::Ok { result } => result,
            Reply::Failed { failure } => return fail(&failure, json),
            Reply::StoppedEarly { failure, result } => {
                if json {
                    print_json(&json!({ "error": failure, "result": result }));
                    return ExitCode::from(failure.kind.exit_code());
                }
                if name == "stage" {
                    let report = match serde_json::from_value(result) {
                        Ok(report) => report,
                        Err(e) => return fail(&client::protocol_mismatch(&name, e), json),
                    };
                    output::emit(&sinex_protocol::stage_report::render(&report));
                } else {
                    print_json(&result);
                }
                return fail(&failure, json);
            }
        };
        let paged = result["page"].is_object() && result["rows"].is_array();
        if !paged {
            if json {
                print_json(&result);
            } else if matches!(name.as_str(), "stage" | "stage-show") {
                let report = match serde_json::from_value(result) {
                    Ok(report) => report,
                    Err(e) => return fail(&client::protocol_mismatch(&name, e), json),
                };
                output::emit(&sinex_protocol::stage_report::render(&report));
            } else if name == "stage-list" {
                let reports: sinex_protocol::stage_report::Reports =
                    match serde_json::from_value(result) {
                        Ok(reports) => reports,
                        Err(e) => return fail(&client::protocol_mismatch(&name, e), json),
                    };
                for report in &reports.stages {
                    output::emit(&sinex_protocol::stage_report::render(report));
                }
            } else if let Some(text) = rendered_text(&result) {
                output::emit(text);
                if !text.ends_with('\n') {
                    output::emit("\n");
                }
            } else {
                print_json(&result);
            }
            return ExitCode::SUCCESS;
        }
        let cursor = result["page"]["cursor"].as_str().map(str::to_string);
        if all {
            collected.extend(result["rows"].as_array().cloned().unwrap_or_default());
            if let Some(c) = cursor {
                let mut arguments = serde_json::to_value(&request)
                    .expect("requests serialize")
                    .as_object()
                    .expect("request is an object")
                    .clone();
                arguments.remove("method");
                arguments.insert("cursor".into(), Value::String(c));
                request = match Request::from_args(&name, arguments) {
                    Ok(request) => request,
                    Err(error) => return fail(&error, json),
                };
                continue;
            }
            let empty = collected.is_empty();
            let mut whole = result.clone();
            whole["rows"] = Value::Array(collected);
            if json {
                print_json(&whole);
            } else {
                let local = output::Local::new(whole["resolved"]["zone"].as_str());
                output::emit(&output::answer(&whole, &local, None));
            }
            return answered(empty);
        }
        if json {
            print_json(&result);
        } else {
            let local = output::Local::new(result["resolved"]["zone"].as_str());
            let hint = next_page_command(spec, &request);
            output::emit(&output::answer(&result, &local, Some(&hint)));
        }
        let empty = cursor.is_none() && result["rows"].as_array().is_some_and(Vec::is_empty);
        return answered(empty);
    }
}

/// A read's exit: 0 when it found rows, 1 when it succeeded and matched
/// nothing, so `sinexctl comparisons … || handle` branches on an empty answer.
fn answered(empty: bool) -> ExitCode {
    if empty {
        ExitCode::from(EMPTY)
    } else {
        ExitCode::SUCCESS
    }
}

/// `backup prepare`: the daemon starts the copy job (hold, exported snapshot,
/// producer state) and keeps its snapshot open while this process copies the
/// dumps and segments through the sibling `sinexd`, so the bulk reads are this
/// process's and stop with it. A failed copy releases its hold.
async fn backup_prepare(
    client: &client::Client,
    args: &serde_json::Map<String, Value>,
    json: bool,
) -> ExitCode {
    let Some(output) = args.get("to").and_then(Value::as_str) else {
        return fail(
            &local(FailureKind::BadRequest, "backup prepare needs --to PATH"),
            json,
        );
    };
    let (job, mut stream) = match client.backup_start(output).await {
        Ok(job) => job,
        Err(e) => return fail(&e.failure("backup"), json),
    };
    let copied = diagnostics::backup_copy(&job, stream.stopped()).await;
    // The copy is done with the snapshot; closing the stream ends it.
    drop(stream);
    match copied {
        Ok(manifest) => {
            let result = json!({"artifact": manifest, "output": output, "hold_open": true});
            print_json(&result);
            ExitCode::SUCCESS
        }
        Err(mut failure) => {
            let hold = serde_json::from_str::<Value>(&job)
                .ok()
                .and_then(|job| job["boundary"]["id"].as_str().map(str::to_owned));
            if let Some(hold) = hold {
                let release = Request::Backup {
                    action: "release".into(),
                    hold: Some(hold.clone()),
                    to: None,
                    page_size: None,
                    cursor: None,
                };
                let note = match client.call(&release).await {
                    Ok((_, Reply::Ok { .. })) => format!("backup hold {hold} released"),
                    Ok((_, Reply::Failed { failure } | Reply::StoppedEarly { failure, .. })) => {
                        format!("backup hold {hold} remains open; releasing it failed: {failure}")
                    }
                    Err(e) => format!("backup hold {hold} remains open; releasing it failed: {e}"),
                };
                failure.message =
                    format!("{}; {note}; incomplete output {output}", failure.message);
            }
            fail(&failure, json)
        }
    }
}

#[cfg(test)]
mod tests;

mod capture_health;
