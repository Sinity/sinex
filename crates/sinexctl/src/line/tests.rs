use super::*;

fn words(args: &[&str]) -> Vec<String> {
    args.iter().map(|word| (*word).into()).collect()
}
fn rows(args: &[&str]) -> Line {
    parse(&words(args)).unwrap().unwrap()
}

#[devkit::test]
fn line_keeps_the_full_deadline_and_explicit_zero_budget() {
    let call = rows(&["--deadline", &u64::MAX.to_string(), "events", "--budget=0"]).request;
    assert_eq!(
        call.deadline,
        command_surface::Deadline::Milliseconds(u64::MAX)
    );
    assert_eq!(call.budget_tokens, command_surface::TokenBudget::Tokens(0));
}

#[devkit::test]
fn lifecycle_flags_belong_to_the_selected_step() {
    let archive = rows(&["--", "archive", "read"]);
    assert_eq!(archive.request.arguments["selection"], "archive");
    assert_eq!(archive.request.arguments["steps"][0]["verb"], "read");
    let line = rows(&[
        "events | fields text as id",
        "archive",
        "--all",
        "--dry-run",
        "read",
    ]);
    let parsed: Rows = serde_json::from_value(line.request.arguments).unwrap();
    parsed.validate().unwrap();
    assert!(matches!(
        parsed.steps.as_slice(),
        [
            Step::Archive(sinex_protocol::rows::Lifecycle {
                all: true,
                dry_run: true
            }),
            Step::Read(_)
        ]
    ));
    let line = rows(&[
        "op:00000000-0000-7000-8000-000000000001",
        "restore",
        "--request-id",
        "restore-once",
    ]);
    assert_eq!(line.request.request_id, "restore-once");
    assert_eq!(line.request.arguments["steps"][0]["verb"], "restore");
    assert_eq!(line.request.arguments["steps"][0]["all"], false);
    assert!(parse(&words(&["events", "archive", "--material", "x"])).is_err());
}

#[devkit::test]
fn local_commands_keep_precedence_and_their_original_options() {
    for command in [
        "status",
        "doctor",
        "store",
        "execution",
        "execution-feed",
        "mcp",
    ] {
        for prefix in [
            vec![],
            vec!["--json"],
            vec!["--endpoint=http://127.0.0.1:7171"],
            vec!["--deadline", "none"],
        ] {
            let mut args = prefix;
            args.push(command);
            assert!(parse(&words(&args)).unwrap().is_none(), "{command}");
        }
    }
    assert!(parse(&words(&["--help"])).unwrap().is_none());
    assert!(parse(&words(&["--json"])).unwrap().is_none());
}

#[devkit::test]
fn command_options_and_selection_flags_keep_separate_owners() {
    for args in [["--all", "replay"], ["replay", "--all"]] {
        assert!(parse(&words(&args)).is_err());
    }
    let allowed = rows(&[
        "replay",
        "--kind",
        "command.reported",
        "--allow-kind",
        "editor.reported",
        "--allow-kind",
        "terminal.reported",
    ]);
    assert_eq!(
        allowed.request.arguments,
        serde_json::json!({
            "kind":["command.reported"], "allow_kind":["editor.reported","terminal.reported"]
        })
    );
    let line = rows(&["--json", "replay", "--every-change", "--dry-run"]);
    assert!(!line.options.all);
    assert_eq!(
        line.request.arguments,
        serde_json::json!({"every_change": true, "dry_run":true})
    );
    let line = rows(&[
        "comparisons",
        "shell.sessions",
        "--page-size",
        "3",
        "--cursor",
        "previous",
        "--all",
    ]);
    assert!(line.options.all);
    assert_eq!(line.request.cursor.as_deref(), Some("previous"));
    assert_eq!(
        line.request.arguments,
        serde_json::json!({"derivation":"shell.sessions","page_size":3})
    );
    let ready = serde_json::to_string(&line.request).unwrap();
    let line = rows(&["--request", &ready]);
    assert!(!line.options.direct && !line.options.all);
}

#[devkit::test]
fn typed_steps_keep_argument_ownership_and_request_metadata() {
    let line = rows(&[
        "--page-size",
        "2",
        "--cursor",
        "population",
        "events",
        "read",
        "--view",
        "trace",
        "--cursor",
        "walk",
        "--page-size",
        "3",
        "save",
        "read",
        "--parameter",
        "source:text",
        "--deadline=none",
        "--request-id",
        "fixture",
        "--json",
    ]);
    assert_eq!(line.request.arguments["selection"], "events");
    assert_eq!(line.request.arguments["page_size"], 2);
    assert_eq!(line.request.cursor.as_deref(), Some("population"));
    assert_eq!(
        line.request.arguments["steps"],
        serde_json::json!([
            {"verb":"read","view":"trace","cursor":"walk","page_size":3},
            {"verb":"save","name":"read","parameter":["source:text"]}
        ])
    );
    assert_eq!(line.request.deadline, command_surface::Deadline::None);
    assert_eq!(line.request.request_id, "fixture");
    assert_eq!(line.request.format, Format::Json);
}

#[devkit::test]
fn literal_selection_and_step_words_do_not_take_stdin_or_command_meaning() {
    let line = rows(&["--", "status", "save", "--", "read"]);
    assert_eq!(line.request.arguments["selection"], "status");
    assert_eq!(line.request.arguments["steps"][0]["name"], "read");
    let line = rows(&["--", "-", "read"]);
    assert_eq!(line.stdin, Stdin::Unused);
    assert_eq!(line.request.arguments["selection"], "-");
    let line = rows(&["-", "read"]);
    assert_eq!(line.stdin, Stdin::References);
    assert_eq!(line.request.arguments["references"], serde_json::json!([]));
}

#[devkit::test]
fn bad_words_and_options_are_refused_before_io() {
    for args in [
        vec!["events", "where", "source", "=", "fixture"],
        vec!["events", "read", "--parameter", "x:text"],
        vec!["events", "save"],
        vec!["--page-size", "0", "events"],
        vec!["--deadline", "later", "events"],
        vec!["--mystery", "events"],
        vec!["--", "events", "save", "name", "--extra", "x"],
    ] {
        assert!(parse(&words(&args)).is_err(), "{args:?}");
    }
}

#[devkit::test]
fn explicit_requests_keep_their_original_identity_and_options() {
    let original = rows(&[
        "events",
        "--cursor",
        "page",
        "save",
        "fixture",
        "--request-id",
        "original",
        "--budget",
        "31",
        "--deadline",
        "none",
    ])
    .request;
    let json = serde_json::to_string(&original).unwrap();
    let line = rows(&["--endpoint", "http://127.0.0.1:7171", "--request", &json]);
    assert_eq!(line.request, original);
    assert_eq!(
        line.options.endpoint.as_deref(),
        Some("http://127.0.0.1:7171")
    );
    assert!(parse(&words(&["--deadline", "5", "--request", &json])).is_err());
    let other = rows(&["events", "save", "fixture"]).request;
    let another = rows(&["events", "save", "fixture"]).request;
    assert_ne!(
        other.request_id, another.request_id,
        "distinct CLI invocations are distinct intentions"
    );
}

#[devkit::test]
fn a_literal_json_word_does_not_change_failure_presentation() {
    let (_, json) = parse(&words(&["events", "save", "--", "--json", "--unknown"]))
        .err()
        .unwrap();
    assert!(!json);
    let (_, json) = parse(&words(&["--json", "events", "read", "--unknown"]))
        .err()
        .unwrap();
    assert!(json);
}

#[devkit::test]
fn operation_undo_keeps_selection_preview_and_request_identity() {
    let line = rows(&[
        "op:00000000-0000-7000-8000-000000000001",
        "undo",
        "--dry-run",
        "--request-id",
        "undo-once",
    ]);
    assert_eq!(line.request.request_id, "undo-once");
    assert_eq!(
        line.request.arguments["selection"],
        "op:00000000-0000-7000-8000-000000000001"
    );
    assert_eq!(
        line.request.arguments["steps"],
        serde_json::json!([{"verb":"undo","dry_run":true,"all":false}])
    );
}

#[devkit::test]
fn help_query_prints_the_query_examples() {
    let words: Vec<String> = ["help", "query"].map(String::from).into();
    let text = help(&words).expect("help query is a topic");
    for (selection, _) in sinex_commands::QUERY_EXAMPLES {
        assert!(text.contains(&format!("sinexctl '{selection}'")), "{text}");
    }
}

#[devkit::test]
fn recall_is_a_verb_with_or_without_a_selection() {
    let path = "/src/tide (notes) \" where cwds = /else";
    for (args, selection, cwd) in [
        (vec!["recall"], None, None),
        (vec!["yesterday", "recall"], Some("yesterday"), None),
        (vec!["last 2h", "recall"], Some("last 2h"), None),
        (
            vec!["latest", "recall", "--cwd", path],
            Some("latest"),
            Some(path),
        ),
        (
            vec!["2026-09-14 08:00 ±90s", "recall"],
            Some("2026-09-14 08:00 ±90s"),
            None,
        ),
    ] {
        let line: Rows = serde_json::from_value(rows(&args).request.arguments).unwrap();
        line.validate().unwrap();
        assert_eq!(line.selection.as_deref(), selection, "{args:?}");
        assert_eq!(
            line.steps,
            [Step::Recall(sinex_protocol::rows::Recall {
                cwd: cwd.map(str::to_owned)
            })],
            "{args:?}"
        );
    }
}

#[devkit::test]
fn declared_reads_use_their_declared_words() {
    let line = rows(&["help", "fields", "command.executed", "--page-size", "3"]);
    assert_eq!(line.request.operation, "fields");
    assert_eq!(
        line.request.arguments,
        serde_json::json!({"kind":"command.executed","page_size":3})
    );
    let line = rows(&["help", "kinds"]);
    assert_eq!(line.request.operation, "kinds");
    let line = rows(&["help", "saved"]);
    assert_eq!(line.request.operation, "saved");
    let line = rows(&["status", "discover", "--last-plan"]);
    assert_eq!(line.request.operation, "discover");
    assert_eq!(line.request.arguments["last_plan"], true);
    let line = rows(&["dev", "complete", "events where "]);
    assert_eq!(line.request.operation, "complete");
    assert_eq!(line.request.arguments["query"], "events where ");
    // Bare status keeps its own command, which adds the local capture report.
    assert!(parse(&words(&["status"])).unwrap().is_none());
}

#[devkit::test]
fn replaced_command_words_are_not_aliases() {
    for args in [
        vec!["show", "sinex:ev/01900000-0000-7000-8000-000000000001"],
        vec!["context", "--since", "2h"],
        vec!["recall", "yesterday"],
        vec!["follow", "events"],
        vec!["kinds", "--kind", "command.executed"],
        vec!["query-complete", "events where "],
    ] {
        assert!(parse(&words(&args)).is_err(), "{args:?}");
    }
}

#[devkit::test]
fn read_follow_streams_one_query_and_nothing_else() {
    let line = rows(&["events where source = synthetic", "read", "--follow"]);
    assert!(line.follow.is_some());
    assert_eq!(
        line.request.arguments["selection"],
        "events where source = synthetic"
    );
    for args in [
        vec!["events", "read", "--follow", "save", "name"],
        vec!["events", "read", "--view", "trace", "--follow"],
        vec!["--page-size", "2", "events", "read", "--follow"],
        vec!["-", "read", "--follow"],
    ] {
        assert!(parse(&words(&args)).is_err(), "{args:?}");
    }
}

#[devkit::test]
fn json_after_query_is_an_option() {
    let line = rows(&["events where exit_code > 0", "--json"]);
    assert!(line.options.json);
    assert_eq!(line.request.format, Format::Json);
    assert_eq!(
        line.request.arguments["selection"],
        "events where exit_code > 0"
    );
    let line = rows(&["yesterday", "recall", "--json"]);
    assert!(line.options.json);
    assert_eq!(line.request.arguments["selection"], "yesterday");
    let line = rows(&["help", "fields", "command.executed", "--json"]);
    assert!(line.options.json);
    assert_eq!(line.request.arguments["kind"], "command.executed");
}

#[devkit::test]
fn double_dash_ends_options() {
    // `--` makes the next word a selection or required word; options after
    // it are still read.
    let line = rows(&["--", "--json", "read", "--deadline", "none"]);
    assert_eq!(line.request.arguments["selection"], "--json");
    assert!(!line.options.json);
    assert_eq!(line.request.deadline, command_surface::Deadline::None);
    let line = rows(&["events", "save", "--", "--page-size"]);
    assert_eq!(line.request.arguments["steps"][0]["name"], "--page-size");
    let line = rows(&["dev", "complete", "--", "--json"]);
    assert_eq!(line.request.arguments["query"], "--json");
    assert!(!line.options.json);
}

#[devkit::test]
fn closed_value_refused_by_parser() {
    let (error, _) = parse(&words(&["events", "read", "--view", "sideways"]))
        .err()
        .unwrap();
    assert_eq!(error.kind, FailureKind::BadRequest);
    for choice in ["full", "trace", "timeline"] {
        assert!(error.message.contains(choice), "{error:?}");
    }
    // Help lists the same choices the parser checks.
    let help = crate::cli().render_long_help().to_string();
    assert!(help.contains("read --view full|trace|timeline"), "{help}");
}

#[devkit::test]
fn time_options_build_one_selection_without_consulting_the_local_clock() {
    let span = rows(&["--from", "yesterday", "--until=today", "read", "--at", "7"]);
    assert_eq!(span.request.arguments["selection"], "yesterday..today");
    assert_eq!(span.request.arguments["steps"][0]["at"], "7");
    assert_eq!(
        rows(&["--around", "14:05 ±2m", "recall"]).request.arguments["selection"],
        "14:05 ±2m"
    );
    for args in [
        vec!["--from", "today"],
        vec!["--around", "today | count"],
        vec!["--from", "now", "--until", "bad"],
    ] {
        assert!(parse(&words(&args)).is_err());
    }
}

#[devkit::test]
fn explain_applies_to_the_whole_line_and_never_starts_a_feed() {
    for words in [
        &["events", "archive", "--explain"],
        &["--explain", "events", "archive"],
    ] {
        let line = rows(words);
        assert_eq!(line.request.arguments["explain"], true);
        assert_eq!(line.request.arguments["steps"][0]["verb"], "archive");
    }
    assert!(parse(&words(&["events", "read", "--follow", "--explain"])).is_err());
}

#[devkit::test]
fn follow_resume_options_require_a_stream_and_a_nonnegative_position() {
    let line = rows(&[
        "events",
        "read",
        "--follow",
        "--after",
        "17",
        "--until-idle",
    ]);
    let options = line.follow.unwrap();
    assert_eq!(options.after, Some(17));
    assert!(options.until_idle);
    for args in [
        vec!["events", "read", "--after", "1"],
        vec!["events", "read", "--follow", "--after=-1"],
        vec!["events", "read", "--until-idle"],
    ] {
        assert!(parse(&words(&args)).is_err(), "{args:?}");
    }
}

#[devkit::test]
fn read_formats_cannot_hide_writes_or_streams() {
    for args in [
        vec!["events", "archive", "--format", "citation"],
        vec!["events", "read", "--format", "schema", "--follow"],
        vec!["events", "--json", "--format=citation"],
        vec!["events", "--format=citation", "--json"],
        vec!["events", "--format=other"],
    ] {
        assert!(parse(&words(&args)).is_err(), "{args:?}");
    }
}

#[devkit::test]
fn raw_read_accepts_only_one_material_without_effects() {
    let material = sinex_model::MaterialId::new();
    let reference = format!("sinex:material/{material}");
    let line = rows(&[&reference, "read", "--view=raw"]);
    assert_eq!(line.request.operation, "material_bytes");
    assert_eq!(line.request.arguments["material"], material.to_string());
    for args in [
        vec!["events", "read", "--view", "raw"],
        vec![&reference, "read", "--view", "raw", "archive"],
        vec![&reference, "read", "--view", "raw", "--follow"],
        vec![&reference, "read", "--view", "raw", "--to", "out"],
        vec![&reference, "read", "--view", "raw", "--explain"],
        vec![&reference, "read", "--view", "raw", "--format", "schema"],
        vec![&reference, "read", "--view", "raw", "--json"],
    ] {
        assert!(parse(&words(&args)).is_err());
    }
}

#[devkit::test]
fn command_paths_and_deadlines_use_the_declared_types() {
    let stage = rows(&[
        "stage",
        "/synthetic/a.zip",
        "/synthetic/b.zip",
        "--parser",
        "takeout",
        "--account",
        "account@example.test",
        "--export-date",
        "2030-01-01",
        "--follow",
    ]);
    assert_eq!(stage.request.operation, "stage");
    assert_eq!(
        stage.request.arguments,
        serde_json::json!({
            "path":["/synthetic/a.zip","/synthetic/b.zip"], "parser":["takeout"], "account":"account@example.test", "export_date":"2030-01-01", "follow":true
        })
    );
    assert_eq!(
        sinex_commands::declarations().request_access(&stage.request),
        Some(command_surface::Access::Write)
    );
    assert!(parse(&words(&["stage"])).is_err());
    for (args, deadline) in [
        (
            ["--deadline", "200", "watch", "list"],
            command_surface::Deadline::Milliseconds(200),
        ),
        (
            ["watch", "--deadline", "none", "list"],
            command_surface::Deadline::None,
        ),
    ] {
        let request = rows(&args).request;
        assert_eq!(request.deadline, deadline);
        assert_eq!(request.arguments["action"], "list");
    }
    assert!(parse(&words(&["--deadline", "-1", "watch", "list"])).is_err());
}
