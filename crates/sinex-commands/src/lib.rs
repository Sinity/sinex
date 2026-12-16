//! Typed declarations for the selection-first surface. Runtime handlers bind
//! these declarations; transports do not reconstruct another schema.
pub mod execution;
mod steps;
use command_surface::{
    ArgumentForm, ArgumentSpec, Deadlines, FailureKind, LatencyClass, OperationDeclarations,
    OperationSpec, RequestOption, TextStyle, ToolFamily,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sinex_protocol::rows::{Rows, RowsReply};
use std::sync::{Arc, LazyLock};
pub use steps::steps;

/// Writes `text` to stdout as a Unix filter for the command-line program
/// `program`: a closed reader ends the process quietly with status 141, and
/// any other write failure ends it with the I/O failure's exit code.
pub fn emit(program: &str, text: &str) {
    use std::io::Write;
    let mut stdout = std::io::stdout().lock();
    if let Err(error) = stdout
        .write_all(text.as_bytes())
        .and_then(|()| stdout.flush())
    {
        if error.kind() == std::io::ErrorKind::BrokenPipe {
            std::process::exit(141);
        }
        eprintln!("{program}: stdout: {error}");
        std::process::exit(i32::from(FailureKind::Io.exit_code()));
    }
}

/// Selections that show the query language, each with what it asks. The
/// read tool's description and `sinexctl help query` print them; a sinexd
/// test binds every one and checks docs/query.md still contains it.
pub const QUERY_EXAMPLES: &[(&str, &str)] = &[
    (
        "rate limit",
        "plain words: a ranked text search over events",
    ),
    (
        "commands where cwd ^ /src/tide AND when in last 7d | sort by when desc",
        "filter a unit by field and time, then sort",
    ),
    (
        "shell-sessions where cwds ^ /src/tide | sort by start desc",
        "another unit with its own fields",
    ),
    (
        "events where event_type = command.executed AND payload.exit_code > 0",
        "typed payload fields of one kind",
    ),
    (
        "commands where since:7d | group by cwd | agg sum(duration) as elapsed | sort by elapsed desc",
        "group, aggregate and sort with explicit pipes",
    ),
    (
        "commands where when in last 7d | group by day(when) | count | fill",
        "counts per logical day, with empty days filled",
    ),
    (
        "failures where source = health.samsung",
        "records a source could not read",
    ),
];

/// The query-language topic of `help`: the selection form and the examples.
pub fn query_help(program: &str) -> String {
    let mut text = format!(
        "A selection is one argument: plain words search, and UNIT where FILTER [| TRANSFORM]... reads a unit.\n\
         Add --explain to show the clock, bounds, fields, plan and requested steps without running them.\n\
         Units include events, commands, shell-sessions, materials, runs, sources, gaps, shapes, archive and failures.\n\
         Filters: F:VALUE natural match, F = VALUE exact, F ^ PREFIX, since:7d, when in yesterday|last 7d|2026-08, F:known, F:unknown, (A | B), AND, OR, NOT.\n\
         Transforms: sort by F [desc], limit N, fields F, ..., group by F, agg FN(F) as NAME, count, fill, first N.\n\
         On a listing or plain read, --format citation prints one event reference per line, --format schema describes the reply offline and --format json prints the complete answer.\n\
         Payload fields are payload.NAME; `{program} fields` lists the declared fields.\n\nExamples:\n"
    );
    for (selection, meaning) in QUERY_EXAMPLES {
        text.push_str(&format!("  {program} '{selection}'\n      {meaning}\n"));
    }
    text.push_str("\nThe query reference is docs/query.md in the Sinex source.\n");
    text
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Status {}

pub fn declarations() -> &'static Arc<OperationDeclarations> {
    &operations().table
}

/// Only operations whose handlers accept scoped producer identities can be
/// requested over NATS. The handler checks grants for the selected inputs.
pub fn accepts_producer(operation: &str) -> bool {
    operations().producer.contains(operation)
}

struct Operations {
    table: Arc<OperationDeclarations>,
    producer: std::collections::BTreeSet<String>,
}

fn operations() -> &'static Operations {
    static OPERATIONS: LazyLock<Operations> = LazyLock::new(|| {
        let mut producer = std::collections::BTreeSet::new();
        let mut shared_request = |name: &str, summary: &str, reason: &str| {
            producer.insert(name.to_owned());
            OperationSpec {
                name: name.into(),
                command: Vec::new(),
                summary: summary.into(),
                reason: reason.into(),
                kind: command_surface::OperationKind::Request { tool: None },
                http_route: Some(format!("/v1/{}", name.replace('_', "-"))),
                latency: LatencyClass::Read,
                failures: vec![
                    FailureKind::BadValue,
                    FailureKind::Refused,
                    FailureKind::NotFound,
                    FailureKind::Internal,
                    FailureKind::NotRunning,
                ],
                access: command_surface::Access::Read,
                arguments: vec![],
                listed: false,
            }
        };
        let mut deadlines = Deadlines::default();
        for class in LatencyClass::ALL {
            deadlines.set(class, Some(sinex_protocol::default_deadline(class)));
        }
        let mut table = OperationDeclarations::builder("sinex", deadlines);
        table
            .declare_cli_global("endpoint", "daemon socket or HTTP endpoint")
            .expect("endpoint is a calling-process option");
        table
            .declare_cli_global("token_file", "file holding the API token")
            .expect("token file is a calling-process option");
        table.accept(RequestOption::Cursor);
        table.accept(RequestOption::BudgetTokens);
        table.accept(RequestOption::Format);
        for (code, kind) in [
            ("no_writer", FailureKind::NotConfigured),
            ("read_pool_busy", FailureKind::Timeout),
            ("statement_timeout", FailureKind::Timeout),
            ("database_unavailable", FailureKind::NotRunning),
            ("writer_stopped", FailureKind::NotRunning),
            ("storage_refused", FailureKind::Refused),
            ("request_conflict", FailureKind::Conflict),
            ("stale", FailureKind::Conflict),
        ] {
            table
                .register_failure_code(code, kind)
                .expect("request failure has one classification");
        }
        // Three access tiers: each tool offers the operations and steps of
        // the tools below it.
        for (name, access, description) in [
            (
                "read",
                command_surface::Access::Read,
                read_description(),
            ),
            (
                "write",
                command_surface::Access::Write,
                "Read evidence, save questions, archive and restore selected chains, and reverse lifecycle operations. Use all for a multirow lifecycle write or dry_run for a preview. Writes retain their receipt across retries. Follow returned ready requests.".to_owned(),
            ),
            (
                "act",
                command_surface::Access::Permanent,
                "Read evidence, save questions, archive and restore selected chains, reverse lifecycle operations, and write moment notes. Operator credentials are required for notes. Retries retain committed receipts.".to_owned(),
            ),
        ] {
            table
                .declare_tool(ToolFamily {
                    name: name.into(),
                    access,
                    description,
                    open_world: false,
                    idempotent: true,
                    destructive: true,
                })
                .expect("each tier is declared once");
        }
        // Material bytes are a file stream. They never enter a tool family.
        let material = OperationSpec {
            name: "material_bytes".into(),
            command: Vec::new(),
            summary: "Read an authorized byte range of one stored material".into(),
            reason: "The caller writes original bytes to a file or escapes them for a terminal"
                .into(),
            kind: command_surface::OperationKind::Request { tool: None },
            http_route: Some("/v1/material-bytes".into()),
            latency: LatencyClass::Read,
            failures: vec![
                FailureKind::BadValue,
                FailureKind::Refused,
                FailureKind::NotFound,
                FailureKind::Internal,
                FailureKind::NotRunning,
            ],
            access: command_surface::Access::Read,
            arguments: vec![],
            listed: false,
        };
        table
            .declare::<sinex_protocol::FetchMaterial, sinex_protocol::reads::MaterialPage>(
                material,
                |page, _| format!("{} bytes from {}", page.bytes.len(), page.material),
            )
            .expect("material reads have no tool surface");
        table
            .declare::<sinex_protocol::PublicContextRequest, sinex_protocol::PublicContext>(
                shared_request(
                    "public_context",
                    "Read the public day and attention settings at one revision",
                    "Clients need the same day, quiet hours and remaining interrupt budget",
                ),
                |context, _| serde_json::to_string(context).expect("public context serializes"),
            )
            .expect("public context binds the public policy fields");
        table.declare::<sinex_protocol::FetchEvents, Vec<sinex_protocol::FetchedEvent>>(
            shared_request("event_page", "Read events by ID in request order", "Each ID resolves to a visible event, an erasure or a refusal at the same snapshot"),
            |events, _| format!("{} requested events", events.len()),
        ).expect("event page binds the typed event list");
        table
            .declare::<sinex_protocol::nats::ExecutionLookup, serde_json::Value>(
                shared_request(
                    "execution",
                    "Read observations for one shell execution",
                    "Join command and terminal observations at a single read position",
                ),
                render_value,
            )
            .expect("execution binds the exact execution lookup");
        table
            .declare::<sinex_protocol::ReplayScopeQuery, sinex_protocol::ReplayScopePage>(
                shared_request(
                    "replay_scope",
                    "Read a page of replayable materials",
                    "Resolve the producer's ordered parts and current reading identities together",
                ),
                |page, _| format!("{} material sequences", page.sequences.len()),
            )
            .expect("replay scope binds the producer selection");
        table
            .declare::<sinex_protocol::SnapshotQuery, sinex_protocol::SnapshotReply>(
                shared_request(
                    "snapshot",
                    "Read the consumer snapshot at its starting position",
                    "Pin the installed catalog and stream before following changes",
                ),
                |page, _| match page {
                    sinex_protocol::SnapshotReply::Page { events, .. } => {
                        format!("{} snapshot events", events.len())
                    }
                    sinex_protocol::SnapshotReply::Restart { reason }
                    | sinex_protocol::SnapshotReply::Unavailable { reason } => reason.clone(),
                },
            )
            .expect("snapshot binds a consumer cursor");
        let mut lifecycle = shared_request(
            "lifecycle",
            "Move or preview a named lifecycle scope",
            "An authenticated caller can archive, restore or undo only within its grants",
        );
        lifecycle.access = command_surface::Access::Write;
        lifecycle.latency = LatencyClass::Write;
        lifecycle.failures.extend([
            FailureKind::BadRequest,
            FailureKind::Conflict,
            FailureKind::StoppedEarly,
        ]);
        table
            .declare::<sinex_protocol::Lifecycle, serde_json::Value>(lifecycle, render_value)
            .expect("lifecycle binds a named scope");
        let mut rows = OperationSpec::request(
            "rows",
            &[],
            "read",
            "Read a selection and apply its typed steps",
            "A selection and its ordered steps are one question",
        );
        rows.failures = vec![
            FailureKind::InvalidQuery,
            FailureKind::UnknownField,
            FailureKind::BadValue,
            FailureKind::NotAQuery,
            FailureKind::Ambiguous,
            FailureKind::StaleCursor,
            FailureKind::NotFound,
            FailureKind::Refused,
            FailureKind::StoppedEarly,
            FailureKind::NotBuilt,
            FailureKind::NotConfigured,
            FailureKind::NotRunning,
            FailureKind::Internal,
        ];
        rows.latency = LatencyClass::Search;
        rows.http_route = Some("/v1/rows".into());
        rows.arguments = vec![ArgumentSpec::new(
            "selection",
            ArgumentForm::Positional,
            "one query or source reference",
        )];
        table
            .declare::<Rows, RowsReply>(rows, render_page)
            .expect("rows request and reply match their declaration");
        table
            .declare_steps("rows", "steps", steps().clone())
            .expect("rows owns the declared step field");
        let mut status = OperationSpec::request(
            "status",
            &["status"],
            "read",
            "Show capture and consumer progress",
            "Health describes the system rather than selected evidence rows",
        );
        status.latency = LatencyClass::Status;
        table
            .declare::<Status, serde_json::Value>(status, render_status)
            .expect("status request matches its declaration");
        let mut sql = OperationSpec::request(
            "sql",
            &["dev", "sql"],
            "read",
            "Run one read-only SQL statement",
            "The reader role, grants and statement remain bound across pages",
        );
        sql.failures = vec![
            FailureKind::BadValue,
            FailureKind::Refused,
            FailureKind::NotFound,
            FailureKind::NotRunning,
            FailureKind::StaleCursor,
            FailureKind::Internal,
        ];
        sql.latency = LatencyClass::Aggregate;
        sql.http_route = Some("/v1/sql".into());
        sql.arguments = vec![
            ArgumentSpec::new("sql", ArgumentForm::Rest, "one read-only SQL statement"),
            ArgumentSpec::new(
                "page_size",
                ArgumentForm::Named,
                "maximum rows in a transport page",
            ),
        ];
        table
            .declare::<sinex_protocol::sql::Sql, sinex_protocol::sql::SqlReply>(sql, |page, _| {
                serde_json::to_string_pretty(page).expect("SQL page serializes")
            })
            .expect("SQL request and page match their declaration");
        let mut kinds = OperationSpec::request(
            "kinds",
            &["help", "kinds"],
            "read",
            "List event kind declarations",
            "Declarations are the registry's, not rows of captured evidence",
        );
        kinds.http_route = Some("/v1/kinds".into());
        let mut fields = OperationSpec::request(
            "fields",
            &["help", "fields"],
            "read",
            "Describe the fields event kinds declare",
            "Fields come from kind declarations, not rows of captured evidence",
        );
        fields.http_route = Some("/v1/fields".into());
        for mut spec in [kinds, fields] {
            spec.failures = vec![
                FailureKind::BadValue,
                FailureKind::StaleCursor,
                FailureKind::NotRunning,
                FailureKind::Internal,
            ];
            spec.arguments = vec![
                ArgumentSpec::new(
                    "kind",
                    ArgumentForm::Positional,
                    "event kind, such as command.executed",
                ),
                ArgumentSpec::new("page_size", ArgumentForm::Named, "rows per page"),
            ];
            table
                .declare::<sinex_protocol::reads::Kinds, serde_json::Value>(spec, render_value)
                .expect("declaration reads match their declaration");
        }
        let mut saved = OperationSpec::request(
            "saved",
            &["help", "saved"],
            "read",
            "List visible saved questions, their names and declared parameters",
            "Only the current, unwithheld definition of each name and author is listed",
        );
        saved.http_route = Some("/v1/saved".into());
        table
            .declare::<sinex_protocol::reads::Saved, serde_json::Value>(saved, render_value)
            .expect("saved questions match their declaration");
        let mut complete = OperationSpec::request(
            "complete",
            &["dev", "complete"],
            "read",
            "Complete the fields a query can use here",
            "Completion suggests text; it reads no rows",
        );
        complete.http_route = Some("/v1/complete".into());
        complete.latency = LatencyClass::Completion;
        complete.listed = false;
        complete.failures = vec![FailureKind::BadValue];
        complete.arguments = vec![ArgumentSpec::new(
            "query",
            ArgumentForm::Rest,
            "query prefix to complete",
        )];
        table
            .declare::<sinex_protocol::reads::Complete, serde_json::Value>(complete, render_value)
            .expect("completion matches its declaration");
        let mut coverage = OperationSpec::request(
            "coverage",
            &["status", "coverage"],
            "read",
            "Show recorded gaps and stretches with missing or unknown source coverage",
            "A successful read without time bounds leaves coverage unknown",
        );
        coverage.http_route = Some("/v1/coverage".into());
        coverage.latency = LatencyClass::Aggregate;
        coverage.failures = vec![
            FailureKind::BadValue,
            FailureKind::NotRunning,
            FailureKind::Internal,
        ];
        coverage.arguments = vec![
            ArgumentSpec::new(
                "first",
                ArgumentForm::Positional,
                "first logical day, YYYY-MM-DD",
            ),
            ArgumentSpec::new(
                "last",
                ArgumentForm::Positional,
                "last logical day, inclusive",
            ),
            ArgumentSpec::new(
                "source",
                ArgumentForm::Repeated,
                "only this source, repeat for more",
            ),
        ];
        table
            .declare::<sinex_protocol::reads::Coverage, sinex_protocol::reads::CoverageReply>(
                coverage,
                |reply, _| serde_json::to_string_pretty(reply).expect("coverage serializes"),
            )
            .expect("coverage matches its declaration");
        let mut discover = OperationSpec::request(
            "discover",
            &["status", "discover"],
            "read",
            "Which inputs this machine has, whether each is captured, and why any is unavailable or excluded",
            "Discovery scans this machine's inputs rather than stored evidence",
        );
        discover.http_route = Some("/v1/discover".into());
        discover.failures = vec![FailureKind::Internal];
        discover.arguments = vec![ArgumentSpec::new(
            "last_plan",
            ArgumentForm::Flag,
            "show the binding runner's most recent discovery plan",
        )];
        table
            .declare::<sinex_protocol::reads::Discover, serde_json::Value>(discover, render_value)
            .expect("discovery matches its declaration");
        table
            .set_tool_default("read", "rows")
            .expect("rows belongs to the read tool");
        Operations {
            table: table.finish(),
            producer,
        }
    });
    &OPERATIONS
}

/// The declared verbs as help lists them: each verb's fields, and the closed
/// values of `read --view`, taken from the schema its parser decodes with.
pub fn verbs_help() -> String {
    let views = schemars::schema_for!(sinex_protocol::rows::ReadView).to_value();
    let views: Vec<_> = views["enum"]
        .as_array()
        .expect("read views are a closed set")
        .iter()
        .filter_map(serde_json::Value::as_str)
        .collect();
    let mut text: Vec<_> = steps()
        .verbs()
        .iter()
        .map(|verb| verb.signature())
        .collect();
    text.push(format!("read --view {}", views.join("|")));
    text.push("read --to DIR".into());
    text.push("sinex:material/ID read --view raw (CLI only, redirect for exact bytes)".into());
    text.join(", ")
}

/// The read tool's description: what it reads, then requests whose
/// selections show the query language.
fn read_description() -> String {
    let mut text = String::from(
        "Read stored evidence, its provenance, recall packs, capture status and coverage, kind declarations, saved questions and read-only SQL. Follow returned ready requests.\nExamples:\n",
    );
    for (selection, _) in QUERY_EXAMPLES {
        text.push_str(&serde_json::json!({"arguments": {"selection": selection}}).to_string());
        text.push('\n');
    }
    text.push_str(concat!(
        "{\"arguments\":{\"selection\":\"events\",\"steps\":[{\"verb\":\"read\"}]}}\n",
        "{\"arguments\":{\"selection\":\"yesterday\",\"steps\":[{\"verb\":\"recall\"}]}}\n",
        "{\"arguments\":{\"selection\":\"last\",\"steps\":[{\"verb\":\"recall\",\"cwd\":\"/src/tide\"}]}}\n",
        "{\"operation\":\"status\",\"arguments\":{}}\n",
        "{\"operation\":\"fields\",\"arguments\":{\"kind\":\"command.executed\"}}\n",
        "{\"operation\":\"saved\",\"arguments\":{}}\n",
        "{\"operation\":\"sql\",\"arguments\":{\"sql\":\"SELECT 1 AS number\"}}",
    ));
    text
}

fn render_page(page: &RowsReply, _: TextStyle) -> String {
    serde_json::to_string_pretty(page).expect("query page serializes")
}

fn render_status(status: &serde_json::Value, _: TextStyle) -> String {
    serde_json::to_string_pretty(status).expect("status serializes")
}

fn render_value(value: &serde_json::Value, _: TextStyle) -> String {
    serde_json::to_string_pretty(value).expect("JSON values serialize")
}

/// The HTTP header in which a client sends [`protocol_identity`]; the daemon
/// refuses a request whose identity is not its own before decoding it
/// (`daemon_protocol_mismatch`). A client that sends none (a browser, a
/// script) is served as before.
pub const PROTOCOL_HEADER: &str = "sinex-protocol";
/// The HTTP header in which a client names its build, so a refusal names
/// both builds.
pub const BUILD_HEADER: &str = "sinex-build";

/// The identity of the protocol between `sinexctl` and `sinexd`: the
/// declared operations served over HTTP, the request envelope and the
/// older command table's arguments
/// ([`command_surface::OperationDeclarations::protocol_identity`]).
pub fn protocol_identity() -> &'static str {
    static IDENTITY: LazyLock<String> = LazyLock::new(|| {
        let declarations = declarations();
        let commands: Vec<_> = sinex_protocol::COMMANDS
            .iter()
            .map(|command| {
                let arguments: Vec<_> = command
                    .args
                    .iter()
                    .map(|argument| {
                        serde_json::json!({
                            "name": argument.name,
                            "kind": format!("{:?}", argument.kind),
                            "required": argument.required,
                        })
                    })
                    .collect();
                serde_json::json!({
                    "name": command.name,
                    "access": command.access,
                    "arguments": arguments,
                })
            })
            .collect();
        declarations.protocol_identity(
            "sinex-api",
            declarations
                .descriptions()
                .iter()
                .filter(|description| description.spec.http_route.is_some()),
            schemars::schema_for!(command_surface::RunnableRequest).to_value(),
            serde_json::json!({ "commands": commands }),
        )
    });
    &IDENTITY
}

/// This build's source revision, as the build recorded it.
pub fn build() -> Option<&'static str> {
    option_env!("SINEX_BUILD")
}
