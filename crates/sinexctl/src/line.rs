//! Selection lines use the declared steps, and declared operations their
//! declared command words; query and reference interpretation remains with
//! the daemon. Only direct command lines can read files or launch a player.
mod bundle;
mod commands;

use command_surface::{
    Failure, FailureKind, Format, RunnableRequest,
    line::{FirstWord, SelectionRules, SplitError},
};
use serde_json::Value;
use sinex_protocol::rows::{Rows, Step};
use std::convert::Infallible;
mod raw;

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReadFormat {
    Citation,
    Schema,
}

#[derive(Default)]
struct Options {
    read_format: Option<ReadFormat>,
    endpoint: Option<String>,
    token_file: Option<String>,
    json: bool,
    has_request_options: bool,
    direct: bool,
    all: bool,
    directory: Option<std::path::PathBuf>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stdin {
    Unused,
    References,
    Request,
}

pub(crate) struct Line {
    request: RunnableRequest,
    options: Options,
    stdin: Stdin,
    whole_sql: bool,
    /// `read --follow`: stream the selection's new rows instead of reading a page.
    follow: Option<super::client::FollowOptions>,
}

struct Rules;
impl SelectionRules for Rules {
    type Additional = Infallible;
    fn is_command(&self, word: &str) -> bool {
        sinex_commands::declarations()
            .descriptions()
            .iter()
            .any(|row| row.spec.command.first().is_some_and(|first| first == word))
            || matches!(
                word,
                "status"
                    | "execution"
                    | "execution-feed"
                    | "mcp"
                    | "doctor"
                    | "store"
                    | "dev"
                    | "help"
                    | "--help"
                    | "-h"
                    | "--version"
                    | "-V"
            )
    }
    // These distinctions do not change a rows request. The daemon owns its
    // saved-query expansion, catalog, query parser and reference resolver.
    fn saved_name(&self, _: &str) -> Option<String> {
        None
    }
    fn is_unit(&self, _: &str) -> bool {
        false
    }
    fn is_row_numbers(&self, _: &str) -> bool {
        false
    }
    fn is_reference(&self, _: &str) -> bool {
        false
    }
    fn additional(&self, _: &str) -> Option<Infallible> {
        None
    }
    fn is_query(&self, _: &str) -> bool {
        true
    }
}

fn bad(message: impl Into<String>) -> Failure {
    Failure::new(FailureKind::BadRequest, message)
}

fn value(args: &[String], index: &mut usize) -> Result<String, Failure> {
    *index += 1;
    args.get(*index)
        .cloned()
        .ok_or_else(|| bad(format!("{} needs a value", args[*index - 1])))
}

fn option(
    args: &[String],
    index: &mut usize,
    request: &mut RunnableRequest,
    options: &mut Options,
) -> Result<bool, Failure> {
    let (name, inline) = args[*index]
        .split_once('=')
        .map_or((args[*index].as_str(), None), |(name, value)| {
            (name, Some(value.to_owned()))
        });
    let mut argument = || inline.clone().map(Ok).unwrap_or_else(|| value(args, index));
    match name {
        "--endpoint" => options.endpoint = Some(argument()?),
        "--token-file" => options.token_file = Some(argument()?),
        "--format" => {
            if options.read_format.is_some() || options.json {
                return Err(bad("choose one output format"));
            }
            match argument()?.as_str() {
                "citation" => options.read_format = Some(ReadFormat::Citation),
                "schema" => options.read_format = Some(ReadFormat::Schema),
                "json" => {
                    options.json = true;
                    request.format = Format::Json;
                }
                _ => return Err(bad("--format expects citation, schema or json")),
            }
        }
        "--json" if options.read_format.is_some() => return Err(bad("choose one output format")),
        "--json" if inline.is_none() => {
            options.json = true;
            request.format = Format::Json;
        }
        "--json" => return Err(bad("--json takes no value")),
        "--request-id" => {
            request.request_id = argument()?;
            options.has_request_options = true;
        }
        "--deadline" => {
            request.deadline = argument()?.parse()?;
            options.has_request_options = true;
        }
        "--budget" => {
            request.budget_tokens = argument()?.parse()?;
            options.has_request_options = true;
        }
        _ => return Ok(false),
    }
    Ok(true)
}

fn listing(
    args: &[String],
    index: &mut usize,
    request: &mut RunnableRequest,
    rows: &mut Rows,
) -> Result<bool, Failure> {
    let (name, inline) = args[*index]
        .split_once('=')
        .map_or((args[*index].as_str(), None), |(name, value)| {
            (name, Some(value.to_owned()))
        });
    let mut argument = || inline.clone().map(Ok).unwrap_or_else(|| value(args, index));
    match name {
        "--page-size" => {
            let size = argument()?
                .parse::<u64>()
                .map_err(|e| bad(format!("page-size needs a positive integer: {e}")))?;
            if size == 0 {
                return Err(bad("page-size needs a positive integer"));
            }
            rows.page_size = Some(size);
        }
        "--cursor" => request.cursor = Some(argument()?),
        "--explain" if inline.is_none() => rows.explain = true,
        "--explain" => return Err(bad("--explain takes no value")),
        "--total" if inline.is_none() => rows.total = true,
        "--total" => return Err(bad("--total takes no value")),
        _ => return Ok(false),
    }
    Ok(true)
}

/// None selects a local command with the original argv intact.
/// Parsing never opens stdin, a token file or a connection.
pub(crate) fn parse(args: &[String]) -> Result<Option<Line>, (Failure, bool)> {
    let mut options = Options::default();
    parse_input(args, &mut options).map_err(|error| (error, options.json))
}

fn command_start(args: &[String]) -> (usize, bool, Option<usize>) {
    let mut all = None;
    let mut index = 0;
    let mut json = false;
    while index < args.len() {
        let (name, inline) = args[index]
            .split_once('=')
            .map_or((args[index].as_str(), false), |(name, _)| (name, true));
        match name {
            "--endpoint" | "--token-file" | "--deadline" | "--request-id" | "--budget"
            | "--cursor" | "--format" => index += if inline { 1 } else { 2 },
            "--json" => {
                json = true;
                index += 1;
            }
            "--all" if !inline => {
                all = Some(index);
                index += 1;
            }
            _ => break,
        }
    }
    (index, json, all)
}

pub(crate) fn help(args: &[String]) -> Option<String> {
    let (index, _, _) = command_start(args);
    let words: Vec<_> = args.get(index..)?.iter().map(String::as_str).collect();
    match words.as_slice() {
        ["dev", "sql", "--help" | "-h"] | ["help", "dev", "sql"] | ["dev", "--help" | "-h"] => {
            Some(sql_help())
        }
        ["help", "query"] => Some(sinex_commands::query_help("sinexctl")),
        [command @ .., "--help" | "-h"] | ["help", command @ ..] => {
            let declarations = sinex_commands::declarations();
            let row = declarations.descriptions().iter().find(|row| {
                !row.spec.command.is_empty()
                    && row.spec.name != "status"
                    && row
                        .spec
                        .command
                        .iter()
                        .map(String::as_str)
                        .eq(command.iter().copied())
            })?;
            declarations
                .help_for(&row.spec.name)
                .map(|help| help.replacen("sinex ", "sinexctl ", 1))
        }
        _ => None,
    }
}

pub(crate) fn sql_help() -> String {
    sinex_commands::declarations()
        .help_for("sql")
        .expect("SQL has declared help")
        .replacen("sinex ", "sinexctl ", 1)
}

/// Whether the words at `start` name a declared operation other than bare
/// `status`, whose command also attaches the local capture report.
fn declared_command(args: &[String], start: usize) -> bool {
    let Some(words) = args.get(start..) else {
        return false;
    };
    sinex_commands::declarations()
        .descriptions()
        .iter()
        .any(|description| {
            !description.spec.command.is_empty()
                && description.spec.name != "status"
                && words.starts_with(&description.spec.command)
        })
}

fn time_options(args: &[String], mut index: usize) -> Result<Option<(String, usize)>, Failure> {
    let mut from = None;
    let mut until = None;
    let mut around = None;
    while index < args.len() {
        let (name, inline) = args[index]
            .split_once('=')
            .map_or((args[index].as_str(), None), |(name, text)| {
                (name, Some(text))
            });
        let target = match name {
            "--from" => &mut from,
            "--until" => &mut until,
            "--around" => &mut around,
            _ => break,
        };
        if target.is_some() {
            return Err(bad(format!("use {name} once")));
        }
        *target = Some(match inline {
            Some(text) => text.to_owned(),
            None => value(args, &mut index)?,
        });
        index += 1;
    }
    let selection = match (from, until, around) {
        (None, None, None) => return Ok(None),
        (Some(start), Some(end), None) => format!("{start}..{end}"),
        (None, None, Some(moment)) => moment,
        _ => return Err(bad("use --from TIME --until TIME or --around TIME")),
    };
    if !sinex_model::query_definition::time_selection(&selection) {
        return Err(bad("expected a complete time selection"));
    }
    Ok(Some((selection, index)))
}

fn parse_input(args: &[String], options: &mut Options) -> Result<Option<Line>, Failure> {
    let (command, json, all) = command_start(args);
    if declared_command(args, command) {
        options.json = json;

        // The list commands own --all. Before their name, move it past the
        // command word without disturbing a literal flag inside an argument.
        let mut reordered;
        let args = if let Some(index) = all {
            reordered = args.to_vec();
            reordered[index..=command].rotate_left(1);
            &reordered[..]
        } else {
            args
        };
        let parsed = sinex_commands::declarations()
            .parse_cli(args, sinex_model::OperationId::new().to_string())?;
        options.direct = sinex_commands::declarations()
            .spec_named(&parsed.request.operation)
            .is_some_and(|spec| spec.command.len() == 1);
        options.json = parsed.json;
        options.all = parsed.calling_process.get("all") == Some(&Value::Bool(true));
        options.endpoint = parsed
            .calling_process
            .get("endpoint")
            .and_then(Value::as_str)
            .map(str::to_owned);
        options.token_file = parsed
            .calling_process
            .get("token_file")
            .and_then(Value::as_str)
            .map(str::to_owned);
        return Ok(Some(Line {
            whole_sql: parsed.request.operation == "sql",
            request: parsed.request,
            options: std::mem::take(options),
            stdin: Stdin::Unused,
            follow: None,
        }));
    }
    if command >= args.len()
        || command_surface::line::classify_first(
            args.get(command).map(String::as_str),
            &Rules,
            sinex_commands::steps(),
        ) == FirstWord::Command
    {
        return Ok(None);
    }
    let mut request = RunnableRequest::new(
        "rows",
        Value::Null,
        sinex_model::OperationId::new().to_string(),
    );
    let mut rows = Rows::default();
    let mut index = 0;
    while index < args.len() {
        if !option(args, &mut index, &mut request, options)? {
            if !listing(args, &mut index, &mut request, &mut rows)? {
                break;
            }
            options.has_request_options = true;
        }
        index += 1;
    }
    if index == args.len() {
        return Ok(None);
    }
    if args[index] == "--request" || args[index].starts_with("--request=") {
        if options.has_request_options {
            return Err(bad(
                "put request metadata inside the complete --request value",
            ));
        }
        let json = match args[index].strip_prefix("--request=") {
            Some(value) => value.to_owned(),
            None => value(args, &mut index)?,
        };
        index += 1;
        if index != args.len() {
            return Err(bad("--request takes one complete typed request"));
        }
        let stdin_request = json == "-";
        if !stdin_request {
            request =
                serde_json::from_str(&json).map_err(|error| bad(format!("request: {error}")))?;
        }
        return Ok(Some(Line {
            request,
            options: std::mem::take(options),
            whole_sql: false,
            follow: None,
            stdin: if stdin_request {
                Stdin::Request
            } else {
                Stdin::Unused
            },
        }));
    }
    let normalized;
    let args = if let Some((selection, end)) = time_options(args, index)? {
        normalized = std::iter::once(selection)
            .chain(args[end..].iter().cloned())
            .collect::<Vec<_>>();
        index = 0;
        normalized.as_slice()
    } else {
        args
    };
    let literal = args[index] == "--";
    if literal {
        index += 1;
        if index == args.len() {
            return Err(bad("-- needs a selection"));
        }
    }
    if !literal && args[index].starts_with('-') && args[index] != "-" {
        return Err(bad(format!("unknown selection option {}", args[index])));
    }
    let first = if literal {
        FirstWord::QueryText
    } else {
        command_surface::line::classify_first(
            args.get(index).map(String::as_str),
            &Rules,
            sinex_commands::steps(),
        )
    };
    if first == FirstWord::Command {
        return Ok(None);
    }
    let stdin = if first == FirstWord::Stdin {
        Stdin::References
    } else {
        Stdin::Unused
    };
    if first != FirstWord::Verb {
        if stdin != Stdin::References {
            rows.selection = Some(args[index].clone());
        }
        index += 1;
    }
    let mut follow = false;
    let mut stream = super::client::FollowOptions::default();
    let mut raw = false;
    while index < args.len() {
        if option(args, &mut index, &mut request, options)? {
            index += 1;
            continue;
        }
        if rows.steps.is_empty() && listing(args, &mut index, &mut request, &mut rows)? {
            index += 1;
            continue;
        }
        let split = sinex_commands::steps()
            .split_step(args, index, |verb, args, index| {
                if verb == "read"
                    && (args[*index] == "--view=raw"
                        || (args[*index] == "--view"
                            && args.get(*index + 1).is_some_and(|v| v == "raw")))
                {
                    if raw {
                        return Err(bad("choose one read view"));
                    }
                    raw = true;
                    if args[*index] == "--view" {
                        *index += 1;
                    }
                    return Ok(true);
                }
                // Destinations and live connections belong to this process.
                // Neither can be supplied by a remote request.
                if verb == "read" && (args[*index] == "--to" || args[*index].starts_with("--to=")) {
                    if options.directory.is_some() {
                        return Err(bad("use one --to directory"));
                    }
                    let path = match args[*index].strip_prefix("--to=") {
                        Some(path) => path.to_owned(),
                        None => value(args, index)?,
                    };
                    if path.is_empty() {
                        return Err(bad("--to needs a directory name"));
                    }
                    options.directory = Some(path.into());
                    return Ok(true);
                }
                if args[*index] == "--explain" {
                    rows.explain = true;
                    return Ok(true);
                }
                if verb == "read" {
                    match args[*index].as_str() {
                        "--follow" => follow = true,
                        "--until-idle" => stream.until_idle = true,
                        word if word == "--after" || word.starts_with("--after=") => {
                            if stream.after.is_some() {
                                return Err(bad("read accepts one --after position"));
                            }
                            let raw = match word.strip_prefix("--after=") {
                                Some(raw) => raw.to_owned(),
                                None => value(args, index)?,
                            };
                            let position = raw.parse::<i64>().map_err(|error| {
                                bad(format!("invalid --after position: {error}"))
                            })?;
                            if position < 0 {
                                return Err(bad("--after requires a nonnegative position"));
                            }
                            stream.after = Some(position);
                        }
                        _ => return option(args, index, &mut request, options),
                    }
                    return Ok(true);
                }
                option(args, index, &mut request, options)
            })
            .map_err(|error| match error {
                SplitError::Arguments(error) | SplitError::Local(error) => error,
                SplitError::UnknownVerb { index } => bad(format!(
                    "{:?} is not a verb; a query is one shell argument",
                    args[index]
                )),
                SplitError::UnknownOption { index } => {
                    bad(format!("unknown step option {}", args[index]))
                }
                SplitError::MissingValue { index } => bad(format!("{} needs a value", args[index])),
                SplitError::MissingArgument { name, .. } => bad(format!("missing {name}")),
            })?;
        index = split.end;
        rows.steps.push(
            serde_json::from_value::<Step>(split.step).map_err(|error| bad(error.to_string()))?,
        );
    }
    if stdin == Stdin::References {
        rows.references = Some(Vec::new());
    }
    if !follow && (stream.after.is_some() || stream.until_idle) {
        return Err(bad("--after and --until-idle require read --follow"));
    }
    if options.directory.is_some()
        && (follow || rows.explain || !matches!(rows.steps.as_slice(), [Step::Read(_)]))
    {
        return Err(bad("--to needs one finite read and no other steps"));
    }
    if options.read_format.is_some()
        && (follow || options.directory.is_some() || !plain_read(&rows))
    {
        return Err(bad("citation and schema need a listing or a plain read"));
    }
    if follow
        && (rows.explain
            || rows.selection.is_none()
            || rows.page_size.is_some()
            || request.cursor.is_some()
            || rows.steps != [Step::Read(Default::default())])
    {
        return Err(bad(
            "read --follow streams one query's new rows: sinexctl 'QUERY' read --follow",
        ));
    }
    if let [Step::Read(read)] = rows.steps.as_slice()
        && read.wait.is_some()
    {
        if options.directory.is_some() || request.cursor.is_some() || raw {
            return Err(bad(
                "wait needs a query without a cursor, raw bytes or output directory",
            ));
        }
        if matches!(request.deadline, command_surface::Deadline::Default) {
            request.deadline = command_surface::Deadline::None;
        }
    }
    if raw && (options.directory.is_some() || options.read_format.is_some() || rows.explain) {
        return Err(bad(
            "raw bytes cannot be combined with --to, --format or --explain",
        ));
    }
    if raw {
        raw::select(&mut request, &rows, follow)?;
    } else {
        request.arguments = serde_json::to_value(rows).expect("rows serialize");
    }
    Ok(Some(Line {
        request,
        options: std::mem::take(options),
        stdin,
        whole_sql: false,
        follow: follow.then_some(stream),
    }))
}

fn plain_read(rows: &Rows) -> bool {
    !rows.explain && (rows.steps.is_empty() || rows.steps == [Step::Read(Default::default())])
}

/// Structured follow-ups retain every request option and never repeat writes.
fn validate(request: &RunnableRequest, format: Option<ReadFormat>) -> Result<(), Failure> {
    if request.request_id.is_empty() {
        return Err(bad("request_id must not be empty"));
    }
    if request.operation != "rows" {
        if format.is_some() {
            return Err(bad("citation and schema need a listing or a plain read"));
        }
        let row = sinex_commands::declarations()
            .descriptions()
            .iter()
            .find(|description| description.spec.name == request.operation)
            .ok_or_else(|| bad(format!("{} is not a declared operation", request.operation)))?;
        for name in row.input_schema["required"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
        {
            if request.arguments.get(name).is_none() {
                return Err(bad(format!("{} needs {name}", request.operation)));
            }
        }
        return Ok(());
    }
    let rows: Rows = serde_json::from_value(request.arguments.clone())
        .map_err(|error| bad(error.to_string()))?;
    if format.is_some() && !plain_read(&rows) {
        return Err(bad("citation and schema need a listing or a plain read"));
    }
    rows.validate()
}

pub(crate) async fn run(mut line: Line) -> std::process::ExitCode {
    use tokio::io::AsyncReadExt;
    let prepared: Result<(), Failure> = async {
        if line.stdin != Stdin::Unused {
            let mut input = String::new();
            tokio::io::stdin()
                .read_to_string(&mut input)
                .await
                .map_err(|error| Failure::new(FailureKind::Io, error.to_string()))?;
            if line.stdin == Stdin::Request {
                line.request = serde_json::from_str(&input)
                    .map_err(|error| bad(format!("request: {error}")))?;
            } else {
                let references: Vec<_> = input
                    .lines()
                    .map(str::trim)
                    .filter(|line| !line.is_empty())
                    .collect();
                line.request.arguments["references"] =
                    serde_json::to_value(references).expect("references serialize");
            }
        }
        validate(&line.request, line.options.read_format)
    }
    .await;
    line.options.json |= line.request.format == Format::Json;
    if let Err(error) = prepared {
        return failure(&error, line.options.json);
    }
    if line.options.read_format == Some(ReadFormat::Schema) {
        let description = sinex_commands::declarations()
            .descriptions()
            .iter()
            .find(|op| op.spec.name == line.request.operation)
            .expect("validated operation");
        super::print_json(&description.output_schema);
        return std::process::ExitCode::SUCCESS;
    }
    let client = match super::client_options(
        line.options.endpoint.clone(),
        line.options.token_file.clone(),
        line.request.deadline,
    ) {
        Ok(client) => client,
        Err(error) => return failure(&error, line.options.json),
    };
    if line.request.operation == "material_bytes" {
        return match raw::write(&client, line.request).await {
            Ok(()) => std::process::ExitCode::SUCCESS,
            Err(error) => failure(&error, false),
        };
    }
    if let Some(stream) = line.follow {
        let selection = line.request.arguments["selection"]
            .as_str()
            .expect("a followed line has a selection")
            .to_owned();
        return follow(&client, &selection, line.options.json, stream).await;
    }
    if line.whole_sql {
        return super::sql::whole(&client, line.request, line.options.json).await;
    }
    if line.request.operation != "rows" {
        return commands::run(&client, line).await;
    }
    if let Some(directory) = &line.options.directory {
        return match bundle::write(&client, line.request, directory).await {
            Ok(pages) => {
                super::print_json(&serde_json::json!({"directory": directory,"pages":pages}));
                std::process::ExitCode::SUCCESS
            }
            Err(error) => failure(&error, line.options.json),
        };
    }
    let answer = match client
        .surface::<sinex_protocol::rows::RowsReply>(&line.request)
        .await
    {
        Ok(answer) => answer,
        Err(error) => command_surface::Answer::error(sinex_commands::request_failure(
            &line.request,
            error.failure("rows"),
        )),
    };
    let exit = match answer.value() {
        Some(rows) if rows.wait_timed_out() => 7,
        Some(rows) => rows
            .failure()
            .map_or_else(|| answer.exit_code(), |error| error.kind.exit_code()),
        None => answer.exit_code(),
    };
    if line.options.read_format == Some(ReadFormat::Citation) {
        if let Some(error) = answer
            .outcome
            .failure()
            .or_else(|| answer.value().and_then(|reply| reply.failure()))
        {
            return failure(error, false);
        }
        let reply = answer.value().expect("successful read");
        if reply
            .population
            .as_ref()
            .is_some_and(|page| page.rows.len() != reply.references.len())
        {
            return failure(&bad("these rows have no individual event citations"), false);
        }
        print_notices(&answer, true);
        for reference in &reply.references {
            super::output::emit(&format!("{reference}\n"));
        }
        print_next(&line, &answer);
        return std::process::ExitCode::from(exit);
    }
    let text = if line.options.json {
        None
    } else if let command_surface::Outcome::Error(error) = &answer.outcome {
        return failure(error, false);
    } else if answer.is_error() {
        // Keep the entire receipt when a later step failed after a commit.
        None
    } else if let Some(rows) = answer.value() {
        match super::output::selection(rows) {
            Ok(text) => text,
            Err(error) => {
                return failure(
                    &crate::client::protocol_mismatch(
                        "rows",
                        format!("invalid trace link: {error}"),
                    ),
                    false,
                );
            }
        }
    } else {
        None
    };
    print_answer(&line, &answer, exit, text)
}

fn print_answer<T: serde::Serialize>(
    line: &Line,
    answer: &command_surface::Answer<T>,
    exit: u8,
    text: Option<String>,
) -> std::process::ExitCode {
    // The complete typed envelope keeps receipts, partial results and ready
    // requests available to scripts as well as a person reading the JSON.
    if let Some(text) = text {
        super::output::emit(&text);
        print_notices(answer, false);
    } else {
        let value = serde_json::to_value(answer).expect("answer serializes");
        super::print_json(&value);
    }
    if !line.options.json {
        print_next(line, answer);
    }
    std::process::ExitCode::from(exit)
}

fn print_notices<T>(answer: &command_surface::Answer<T>, citation: bool) {
    for note in &answer.envelope.notes {
        if citation {
            eprintln!("{note}");
        } else {
            super::output::emit(&format!("{note}\n"));
        }
    }
    if let command_surface::Outcome::Degraded { missing, .. } = &answer.outcome {
        eprintln!("incomplete answer: {}", missing.join(", "));
    }
    for omission in &answer.envelope.left_out {
        eprintln!(
            "omitted: {}",
            serde_json::to_string(omission).expect("omission serializes")
        );
    }
}

fn print_next<T>(line: &Line, answer: &command_surface::Answer<T>) {
    let mut program = "sinexctl".to_string();
    for (flag, value) in [
        ("--endpoint", line.options.endpoint.as_ref()),
        ("--token-file", line.options.token_file.as_ref()),
    ] {
        if let Some(value) = value {
            program.push_str(&format!(
                " {flag} {}",
                command_surface::quote_argument(value)
            ));
        }
    }
    for next in &answer.envelope.next {
        let request = serde_json::to_string(&next.request).expect("request serializes");
        let label = serde_json::to_string(&next.label).expect("label serializes");
        let citation = line.options.read_format == Some(ReadFormat::Citation);
        let format = if citation { " --format citation" } else { "" };
        let next = format!(
            "next: {label}: {program}{format} --request {}",
            command_surface::quote_argument(&request)
        );
        if citation {
            eprintln!("{next}");
        } else {
            super::output::emit(&format!("{next}\n"));
        }
    }
}

/// `read --follow`: each new matching row, once, in commit order.
async fn follow(
    client: &super::Client,
    query: &str,
    json: bool,
    stream: super::client::FollowOptions,
) -> std::process::ExitCode {
    let local = super::output::Local::new(None);
    if !json {
        super::output::emit("# times in UTC\n");
    }
    let result = client
        .follow(query, stream, |change, position, row| {
            if json {
                super::output::emit(&format!(
                    "{}\n",
                    serde_json::json!({"change":change,"position":position,"row":row})
                ));
            } else {
                let columns = row
                    .as_object()
                    .expect("validated follow row")
                    .keys()
                    .cloned()
                    .collect::<Vec<_>>();
                let table = super::output::table(&columns, &[row], &local);
                super::output::emit(&format!("# {change} at {position}\n{table}\n"));
            }
        })
        .await;
    match result {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => super::fail(&error.failure("follow"), json),
    }
}

/// Selection lines report the same typed failure envelope as their HTTP owner.
pub(crate) fn failure(error: &Failure, json: bool) -> std::process::ExitCode {
    if json {
        super::print_json(
            &serde_json::to_value(command_surface::Answer::<Value>::error(error.clone()))
                .expect("failure serializes"),
        );
        std::process::ExitCode::from(error.kind.exit_code())
    } else {
        super::fail(error, false)
    }
}

#[cfg(test)]
mod tests;
